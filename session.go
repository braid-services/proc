package proc

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"time"
)

var (
	// errDisconnected is why Disconnect dropped a link, or a dial.
	errDisconnected = errors.New("disconnected")
	// errSessionEnded is why a dial's link was dropped: this node ended its
	// session with the peer while it dialed (see finishDial).
	errSessionEnded = errors.New("the session it was dialed in ended")
	// errUnread is why a session ended when a link from the peer came after
	// its next one, and was not read (see installIn).
	errUnread = errors.New("a link from it came after its next one, unread")
	// errGivenUp is why admitIn refuses a link whose Hello came before that
	// of a link from the peer that went in already.
	errGivenUp = errors.New("a later link from it went in")
)

// peerState is what this node holds of one peer name, under n.mu. A peer
// whose incarnation this node has seen, by a link or from Membership, keeps
// it for as long as the node runs, since newest is never forgotten. One
// never met has it while a dial to it is under way or backs off, and until
// the next look at it once the backoff has run out (see backedOff, prune).
type peerState struct {
	out     *outLink // the link this node sends on
	in      *inLink  // the link the peer sends this node on (see serveLink)
	dialing *dialOp  // the dial under way, which its senders share
	backoff *redial  // while its last dial failed or its link ended young
	dials   uint64   // the dialed links that went in (LinkInfo.Reconnects)
	newest  uint64   // the newest incarnation seen, never forgotten (see stale)
	epochs  uint64   // the sessions with it that ended (see supersede)
	lastIn  helloNo  // the inbound link that went in last (see serveLink)
	// settling counts the changes to its links that were decided under
	// n.mu and are still being carried out: a teardown until the peer is
	// declared down, a new inbound link until it is announced. A new link
	// waits for none to be under way (n.settled), an inbound one in
	// admitIn and a dialed one in admitOut, so nothing the new session
	// carries overtakes the old session's Downs, and the old session's end
	// fails nothing that went on the new one.
	settling int
	// announcing counts the sessions with the peer that began (see linkUp)
	// and are still being announced: the end of one is announced only after
	// it, so the peer's link events come up, down, in that order.
	announcing int
}

// record returns name's peerState, made if it has none. Called with n.mu
// held, not shared.
func (n *Node) record(name string) *peerState {
	p := n.peers[name]
	if p == nil {
		p = &peerState{}
		n.peers[name] = p
	}
	return p
}

// known returns a copy of name's peerState, to read: empty if it has none.
// Called with n.mu held, shared or not.
func (n *Node) known(name string) peerState {
	if p := n.peers[name]; p != nil {
		return *p
	}
	return peerState{}
}

// setOut makes l, or nil, the link to peer, whose peerState is p. Called
// with n.mu held, not shared. Once closeLinks has left no copy, there is
// none to change.
func (n *Node) setOut(p *peerState, peer string, l *outLink) {
	p.out = l
	cur := n.outs.Load()
	if cur == nil {
		return
	}
	outs := maps.Clone(*cur)
	if l == nil {
		delete(outs, peer)
	} else {
		outs[peer] = l
	}
	n.outs.Store(&outs)
}

// prune drops name's peerState once it holds nothing, as when a dial to a
// peer never met has ended and its backoff with it. Called with n.mu held,
// not shared, at the end of what emptied it: a caller may hold the
// peerState until then.
func (n *Node) prune(name string) {
	if n.known(name) == (peerState{}) {
		delete(n.peers, name)
	}
}

// unsettled reports whether a change to any peer's links, or the
// announcement of a session's start, is under way: a count below zero, a
// settle with no change, is one that never settles. Called with n.mu held.
func (n *Node) unsettled() bool {
	for _, p := range n.peers {
		if p.settling != 0 || p.announcing != 0 {
			return true
		}
	}
	return false
}

// stale refuses peer, an incarnation of a node this node is to link with,
// if it has seen a newer one of that node: an instance that was replaced and
// still runs, a partition healed after failover or two processes given one
// name, would otherwise take the links of the instance that replaced it, and
// the two would knock each other off them for as long as both ran. The
// newest is never forgotten, by Disconnect or by Membership reporting it
// gone: an incarnation linking after that would count as restarted, and
// take back the session count. Called with n.mu held, shared or not.
func (n *Node) stale(peer NodeID) error {
	if newest := n.known(peer.Name).newest; peer.Incarnation < newest {
		return fmt.Errorf("proc: %v is an old incarnation: %s has seen %v", peer, n.id.Name, NodeID{Name: peer.Name, Incarnation: newest})
	}
	return nil
}

// meet judges peer, an incarnation of a node that links with this one or
// that Membership reports up: it refuses a stale one, and records a newer
// one than it has seen, whose links with an older one must then go, for the
// reason why. Called with n.mu held.
func (n *Node) meet(peer NodeID) (why, stale error) {
	if err := n.stale(peer); err != nil {
		return nil, err
	}
	if peer.Incarnation > n.known(peer.Name).newest {
		n.record(peer.Name).newest = peer.Incarnation
		return errors.New("restarted as incarnation " + itoa(peer.Incarnation)), nil
	}
	return nil, nil
}

// supersede makes way for a link with peer. It refuses a stale incarnation,
// and drops the peer's links if they are with an older incarnation, if the
// peer counts more ended sessions than this node (session, from its
// handshake), or, with replace, if an inbound link from the same
// incarnation is in already, which the peer gave up. After a restart or an
// end it takes the peer's count rather than count one more, so that both
// ends agree (I08; docs/DESIGN.md, "Sessions are counted on both ends").
// Called with n.mu held, which it lets go of while it drops links: it
// reports whether it did, and the caller then judges afresh.
func (n *Node) supersede(peer NodeID, session uint64, replace bool) (dropped bool, err error) {
	why, err := n.meet(peer)
	if err != nil {
		return false, err
	}
	restarted := why != nil
	ended := !restarted && session > n.known(peer.Name).epochs
	switch {
	case ended:
		why = errors.New("it ended its session with " + n.id.Name)
	case why == nil && replace && n.known(peer.Name).in != nil:
		why = errors.New("replaced by a new link")
	}
	var out *outLink
	var in *inLink
	if why != nil {
		out, in = n.takeLinks(peer.Name)
	}
	if restarted || ended {
		// Taken, not counted: a new incarnation counts its own, from 0.
		n.record(peer.Name).epochs = session
	}
	if out == nil && in == nil {
		return false, nil
	}
	n.mu.Unlock()
	n.linksLost(out, in, why)
	n.mu.Lock()
	return true, nil
}

// admitOut judges the incarnation a dial reached, before its link goes in:
// the links with an older one go first. It waits, as admitIn does for an
// inbound link, until no change to the peer's links is under way: a session
// whose end is still being carried out has yet to fail its calls and fire
// its monitors, which must not reach what goes on the new link. Called with
// n.mu held, which it lets go of while it waits and while it drops links.
func (n *Node) admitOut(peer NodeID, session uint64) error {
	for {
		for n.known(peer.Name).settling > 0 && n.phase != phaseStopped {
			n.settled.Wait()
		}
		if dropped, err := n.supersede(peer, session, false); !dropped {
			return err
		}
	}
}

// admitIn is admitOut for an inbound link, numbered no. It waits the same
// way, and refuses the link once the node has stopped (ErrNodeStopped), if a
// link from the peer whose Hello came later went in already, which this one
// was given up for (errGivenUp), or if a newer incarnation came up since its
// Hello (see stale). Called with n.mu held, which it lets go of while it
// waits and while it drops links.
func (n *Node) admitIn(peer NodeID, no helloNo, session uint64) error {
	for {
		if n.phase == phaseStopped {
			return ErrNodeStopped
		}
		if n.known(peer.Name).settling > 0 {
			n.settled.Wait()
			continue
		}
		if no.before(n.known(peer.Name).lastIn) && n.stale(peer) == nil {
			return errGivenUp
		}
		if dropped, err := n.supersede(peer, session, true); !dropped {
			return err
		}
	}
}

// outLost handles the outbound link l breaking: it drops l, and the next send
// dials again. It declares the peer down only if no inbound link is left;
// otherwise the inbound link's end does, once all it carried is dispatched
// (I07; docs/DESIGN.md, "A peer going down"). A link that ends within
// DialTimeout of coming up counts as a failed dial (Config.DialBackoff).
func (n *Node) outLost(l *outLink, err error) {
	peer := l.peer.Name
	young := time.Since(l.established) < n.cfg.DialTimeout
	var ended error
	var why string
	if young {
		ended = fmt.Errorf("its link ended %v after it came up: %w", time.Since(l.established).Round(time.Millisecond), cmp.Or(err, ErrNoConnection))
		why = wireText(ended.Error())
	}
	n.mu.Lock()
	current := n.known(peer).out == l
	down := current && n.known(peer).in == nil
	backOff := current && young && n.cfg.DialBackoff >= 0 //nomutant:conditionals-boundary DialBackoff is never 0: NewNode makes it 5s
	if current {
		n.setOut(n.record(peer), peer, nil)
	}
	if backOff {
		n.failedDial(peer, ended, why, l.wait)
	}
	if current {
		n.closing++
	}
	if down {
		p := n.record(peer)
		p.epochs++
		p.settling++
	}
	n.mu.Unlock()
	if current {
		defer n.closed(l)
	}
	if down {
		defer n.settle(peer)
	}
	l.close(err)
	if backOff {
		n.log.Warn("outbound link ended soon after it came up; backing off", "peer", peer, "err", err)
	}
	switch {
	case down:
		n.peerDown(l.peer, err)
	case current:
		n.log.Debug("outbound link lost; waiting for inbound", "peer", peer, "err", err)
	}
}

// inLost handles the inbound link l ending: the peer is down, and the link
// to it goes too.
func (n *Node) inLost(l *inLink, err error) {
	peer := l.peer.Name
	n.mu.Lock()
	current := n.known(peer).in == l
	var out *outLink
	if current {
		out, _ = n.takeLinks(peer)
	}
	n.mu.Unlock()
	if !current {
		l.close() // already handled
		return
	}
	n.linksLost(out, l, err)
}

// takeLinks removes both links with peer, in the critical section that
// judged them. If it took any, the session with the peer has ended (see
// supersede), and the peer's links are settling until linksLost has
// declared it down. Called with n.mu held.
func (n *Node) takeLinks(peer string) (out *outLink, in *inLink) {
	p := n.peers[peer]
	if p == nil || (p.out == nil && p.in == nil) {
		return nil, nil
	}
	out, in = p.out, p.in
	if out != nil {
		n.setOut(p, peer, nil)
	}
	p.in = nil
	p.settling++
	p.epochs++
	return out, in
}

// linksLost closes links taken with takeLinks, at least one of them, and
// declares their peer down.
func (n *Node) linksLost(out *outLink, in *inLink, err error) {
	var id NodeID
	if out != nil {
		id = out.peer
	}
	if in != nil {
		id = in.peer
	}
	if out != nil {
		// Counted while settling still is, so Stop sees one or the other.
		n.mu.Lock()
		n.closing++
		n.mu.Unlock()
		defer n.closed(out)
	}
	defer n.settle(id.Name)
	if out != nil {
		out.close(err)
	}
	if in != nil {
		in.close()
	}
	n.peerDown(id, err)
}

// closed uncounts l, an outbound link counted in closing and closed, once
// its writer is quiet (see outLink.quiet), on a goroutine of its own: the
// teardown goes on, and the writer, which may be the caller, reports what
// it failed to write meanwhile. Stop waits for closing, so for it.
func (n *Node) closed(l *outLink) {
	go unlabelled(func() {
		l.quiet()
		n.mu.Lock()
		n.closing--
		n.mu.Unlock()
		n.settled.Broadcast()
	})()
}

// settle ends a change to peer's links begun under n.mu (see settling).
func (n *Node) settle(peer string) {
	n.mu.Lock()
	n.record(peer).settling--
	n.mu.Unlock()
	n.settled.Broadcast()
}

func (n *Node) peerDown(id NodeID, err error) {
	n.nodeDown(id.Name, err)
	n.linkDown(id, err)
}

// nodeDown fails everything that depended on peer: pending calls get
// ErrNoConnection, monitors of its processes fire Down{noconnection}, links
// to them exit their processes with noconnection, and monitors and links its
// processes held on ours are dropped.
func (n *Node) nodeDown(peer string, err error) {
	n.mu.RLock()
	procs := n.procs.all()
	n.mu.RUnlock()
	var failed []*pendingCall
	n.pendingMu.Lock()
	for ref, pc := range n.pending {
		if pc.node == peer {
			delete(n.pending, ref)
			failed = append(failed, pc)
		}
	}
	n.pendingMu.Unlock()
	// The cause travels with the error (a transport error, "left the
	// cluster"); LinkError matches ErrNoConnection either way.
	cause := cmp.Or(err, ErrNoConnection)
	for _, pc := range failed {
		pc.ch <- callResult{err: &LinkError{Peer: peer, Err: cause}}
	}
	for _, p := range procs {
		downs, exits := p.peerDown(peer)
		for _, d := range downs {
			p.push(item{from: d.PID, down: &d})
		}
		for _, e := range exits {
			p.exitSignal(e.PID, e.Name, e.Reason)
		}
	}
	n.log.Debug("node down", "peer", peer, "err", err)
}

// linkUp announces that a session with peer began: its first link, either
// way, came up. Its end is announced once (linkDown), when the peer is
// declared down; a link that breaks and comes back within the session is
// neither. The caller counted it in announcing, under n.mu, in the
// critical section that installed the link.
func (n *Node) linkUp(peer NodeID) {
	defer func() { // even if a hook panics
		n.mu.Lock()
		n.record(peer.Name).announcing--
		n.mu.Unlock()
		n.settled.Broadcast()
	}()
	for _, f := range n.hooks.linkUp {
		f(peer)
	}
}

// linkDown announces that the session with peer ended, after its start if
// that is still being announced.
func (n *Node) linkDown(peer NodeID, err error) {
	n.mu.Lock()
	for n.known(peer.Name).announcing > 0 {
		n.settled.Wait()
	}
	n.mu.Unlock()
	for _, f := range n.hooks.linkDown {
		f(peer, err)
	}
}
