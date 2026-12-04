package proc

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

var (
	// errDisconnected is why Disconnect dropped a link, or a dial.
	errDisconnected = errors.New("disconnected")
	// errSessionEnded is why a dial's link was dropped: this node ended its
	// session with the peer while it dialed (see finishDial).
	errSessionEnded = errors.New("the session it was dialed in ended")
	// errUnread is why a session ended when a link from the peer came after
	// its next one, and was not read (see serveLink).
	errUnread = errors.New("a link from it came after its next one, unread")
)

// stale refuses peer, an incarnation of a node this node is to link with,
// if it has seen a newer one of that node: an instance that was replaced and
// still runs, a partition healed after failover or two processes given one
// name, would otherwise take the links of the instance that replaced it, and
// the two would knock each other off them for as long as both ran. The
// newest is never forgotten, by Disconnect or by Membership reporting it
// gone: an incarnation linking after that would count as restarted, and
// take back the session count. Called with n.mu held, shared or not.
func (n *Node) stale(peer NodeID) error {
	if newest := n.newest[peer.Name]; peer.Incarnation < newest {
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
	if peer.Incarnation > n.newest[peer.Name] {
		n.newest[peer.Name] = peer.Incarnation
		return errors.New("restarted as incarnation " + itoa(peer.Incarnation)), nil
	}
	return nil, nil
}

// supersede makes way for a link with peer: it refuses a stale incarnation,
// and drops the links with an older one; the links of a session the peer
// says it ended, session being its count of ended sessions; and, if replace
// is set, an inbound link from the same one, which lost its session. It
// reports whether it dropped any; it lets go of n.mu while it does, so the
// caller then judges afresh. Called with n.mu held.
//
// Each node counts, per peer, the sessions with it that ended (n.epochs):
// one more each time it declares the peer down, and each link says how many,
// the dialer in its metadata and the server in its Hello. The peer ends its
// session when its link from this node ends, or it declares this node down
// for another reason (Disconnect, Membership), and this node sees its links
// end then too, unless it had none, or opened one the peer had ended by the
// time it came up. Then only the count tells it: it takes the peer's, rather
// than count one more, so that the two agree. It takes a new incarnation's
// count too, whatever it is, once the links with the old one are gone. A
// dialer that hears a smaller count than its own dialed in a session it
// ended since, and drops the link (see finishDial).
func (n *Node) supersede(peer NodeID, session uint64, replace bool) (dropped bool, err error) {
	why, err := n.meet(peer)
	if err != nil {
		return false, err
	}
	restarted := why != nil
	ended := !restarted && session > n.epochs[peer.Name]
	switch {
	case ended:
		why = errors.New("it ended its session with " + n.id.Name)
	case why == nil && replace && n.in[peer.Name] != nil:
		why = errors.New("replaced by a new link")
	}
	var out *outLink
	var in *inLink
	if why != nil {
		out, in = n.takeLinks(peer.Name)
	}
	if restarted || ended {
		// Taken, not counted: a new incarnation counts its own, from 0.
		n.epochs[peer.Name] = session
	}
	if out == nil && in == nil {
		return false, nil
	}
	n.mu.Unlock()
	n.linksLost(out, in, why)
	n.mu.Lock()
	return true, nil
}

// admit judges the incarnation a dial reached, before its link goes in: the
// links with an older one go first. It waits, as an inbound link does, until
// no change to the peer's links is under way: a session whose end is still
// being carried out has yet to fail its calls and fire its monitors, which
// must not reach what goes on the new link. Called with n.mu held, which it
// lets go of while it waits and while it drops links.
func (n *Node) admit(peer NodeID, session uint64) error {
	for {
		for n.settling[peer.Name] > 0 && !n.stopped {
			n.settled.Wait()
		}
		if dropped, err := n.supersede(peer, session, false); !dropped {
			return err
		}
	}
}

// outLost handles the outbound link l breaking.
//
// The two directions are independent streams, so an envelope the peer sent
// can still be in flight on the inbound link when the outbound one fails.
// The peer is therefore declared down only once the inbound link has ended
// (everything it sent has then been dispatched, in order), or when there is
// no inbound link at all. An outbound failure alone just drops that link; the
// next send dials again. A peer that ended the session itself, and dialed
// again before this node saw its link from it end, says so in the handshake:
// in its metadata if it dials, in its Hello if this node does (see
// supersede).
//
// A link that ends within DialTimeout of coming up counts as a dial that
// failed (Config.DialBackoff): a path to the peer that keeps breaking then
// fails sends at once for a while, rather than redial at every send.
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
	current := n.out[peer] == l
	in := n.in[peer]
	down := current && in == nil
	backOff := current && young && n.cfg.DialBackoff >= 0 //nomutant:conditionals-boundary DialBackoff is never 0: NewNode makes it 5s
	if current {
		delete(n.out, peer)
	}
	if backOff {
		n.failedDial(peer, ended, why, l.wait)
	}
	if current {
		n.closing++
	}
	if down {
		n.epochs[peer]++
		n.settling[peer]++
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
	current := n.in[peer] == l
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
func (n *Node) takeLinks(peer string) (*outLink, *inLink) {
	out, in := n.out[peer], n.in[peer]
	if out != nil || in != nil {
		delete(n.out, peer)
		delete(n.in, peer)
		n.settling[peer]++
		n.epochs[peer]++
	}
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
	if n.settling[peer]--; n.settling[peer] == 0 {
		delete(n.settling, peer)
	}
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
	procs := slices.Collect(maps.Values(n.procs))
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
	cause := err
	if cause == nil {
		cause = ErrNoConnection
	}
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
// neither. The caller counted it in n.announcing, under n.mu, in the
// critical section that installed the link.
func (n *Node) linkUp(peer NodeID) {
	defer func() { // even if a hook panics
		n.mu.Lock()
		if n.announcing[peer.Name]--; n.announcing[peer.Name] == 0 {
			delete(n.announcing, peer.Name)
		}
		n.mu.Unlock()
		n.settled.Broadcast()
	}()
	if n.hooks != nil {
		n.hooks.OnLinkUp(peer)
	}
}

// linkDown announces that the session with peer ended, after its start if
// that is still being announced.
func (n *Node) linkDown(peer NodeID, err error) {
	n.mu.Lock()
	for n.announcing[peer.Name] > 0 {
		n.settled.Wait()
	}
	n.mu.Unlock()
	if n.hooks != nil {
		n.hooks.OnLinkDown(peer, err)
	}
}
