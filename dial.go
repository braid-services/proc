package proc

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"google.golang.org/grpc"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// outTo returns the link to peer, or nil if there is none. The caller holds
// n.mu, shared or not.
func (n *Node) outTo(peer string) (*outLink, error) {
	if n.phase == phaseStopped {
		return nil, ErrNodeStopped
	}
	if p := n.peers[peer]; p != nil { // in place, not a copy: every remote send reads it
		return p.out, nil
	}
	return nil, nil
}

type dialOp struct {
	done      chan struct{}
	l         *outLink
	err       error
	forgotten bool // Disconnect or Membership's Up came during the dial; guarded by n.mu
	// disconnected is set when Disconnect came during the dial, which drops
	// the link it makes; guarded by n.mu.
	disconnected bool
	// answers are replies and Downs that dispatch made while the dial was
	// under way, written first once the link is up; cut holds the inbound
	// links they answer, which a dial that fails cuts. Guarded by n.mu.
	answers []*procv1.Envelope
	cut     []*inLink
}

// getOut returns the link to peer, dialing if there is none. Concurrent
// callers share one dial, which runs on its own goroutine: a caller whose ctx
// ends stops waiting, and the dial goes on for the others. A dial whose link
// was opened in a session that ended meanwhile is dialed again for its
// callers, once: that session was not theirs. (A peer's Hello counts at least
// as many ended sessions as the dial said, so the second dial goes through
// unless yet another session ends meanwhile, or the peer is not one.)
func (n *Node) getOut(ctx context.Context, peer string) (*outLink, error) {
	if peer == "" {
		return nil, errors.New("proc: empty destination node")
	}
	if !validNode(peer) {
		return nil, errors.New("proc: the destination node's name cannot be a node's (see Config.Name)")
	}
	l, err := n.getOutOnce(ctx, peer)
	if errors.Is(err, errSessionEnded) {
		l, err = n.getOutOnce(ctx, peer)
	}
	return l, err
}

func (n *Node) getOutOnce(ctx context.Context, peer string) (*outLink, error) {
	// A send over a live link only reads, so it shares n.mu.
	n.mu.RLock()
	l, err := n.outTo(peer)
	n.mu.RUnlock()
	if l != nil || err != nil {
		return l, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err // it would not wait for the dial, so it starts none
	}
	n.mu.Lock()
	if l, err := n.outTo(peer); l != nil || err != nil { // it came up, or the node stopped
		n.mu.Unlock()
		return l, err
	}
	d, err := n.dialFor(peer)
	n.mu.Unlock()
	if err != nil {
		return nil, err
	}
	select {
	case <-d.done:
		return d.l, d.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// dialFor returns the dial to peer, starting one if none is under way, or
// why sends to peer fail at once. Called with n.mu held, while the node is
// not stopped and has no link to peer.
func (n *Node) dialFor(peer string) (*dialOp, error) {
	d := n.known(peer).dialing
	// While dials to peer fail, sends fail at once rather than wait for one.
	// The first send after the wait starts the next dial, and waits for it
	// alone: a hung peer then holds one sender at a time, not all of them.
	if r := n.backedOff(peer); r != nil && r.holds(d != nil) {
		next := "the next dial is under way"
		if d == nil {
			next = fmt.Sprintf("next dial in %v", max(time.Until(r.at), time.Millisecond).Round(time.Millisecond))
		}
		// r.why: r.err's Error is the Resolver's or an interceptor's code.
		return nil, &LinkError{Peer: peer, Err: &dialFailed{text: "dialing it failed, " + next + ": " + r.why, err: r.err}, Unsent: true}
	}
	if d == nil {
		d = &dialOp{done: make(chan struct{})}
		n.record(peer).dialing = d
		// Under n.mu, and only while not stopped: Stop's Wait sees every Add.
		// A sender starts the dial, and the link it makes is no process's.
		n.dialWG.Go(unlabelled(func() { n.finishDial(peer, d) }))
	}
	return d, nil
}

// redial is a peer whose last dial failed, or whose link ended young: sends
// to it fail at once until at.
type redial struct {
	at   time.Time
	wait time.Duration // before jitter; the next failure doubles it
	err  error         // why the last dial failed
	why  string        // err's text, taken outside n.mu
}

// holds reports whether sends still fail at once: until at, and after it
// while the dial the first send then started is under way (dialing).
func (r *redial) holds(dialing bool) bool { return dialing || time.Now().Before(r.at) }

// dialFailed is why a send fails at once while dials to its peer back off:
// its text, made from the failed dial's error's text taken outside n.mu, and
// that error, which it wraps.
type dialFailed struct {
	text string
	err  error
}

func (e *dialFailed) Error() string { return e.text }
func (e *dialFailed) Unwrap() error { return e.err }

// backedOff returns peer's backoff, or nil. One whose wait ended more than
// DialBackoff ago is forgotten: nothing has been sent to the peer for that
// long, so its next failure starts the doubling afresh. Called with n.mu
// held, not shared: a caller that sets neither dialing nor backoff after it,
// as Info, prunes.
func (n *Node) backedOff(peer string) *redial {
	p := n.peers[peer]
	if p == nil {
		return nil
	}
	if p.backoff != nil && time.Since(p.backoff.at) > n.cfg.DialBackoff {
		p.backoff = nil
	}
	return p.backoff
}

// failedDial backs off from peer after a dial to it failed, or a link to it
// ended young, which prev, the wait its dial came after, then doubles.
// Called with n.mu held.
func (n *Node) failedDial(peer string, err error, why string, prev time.Duration) {
	limit := n.cfg.DialBackoff
	if limit < 0 { //nomutant:conditionals-boundary DialBackoff is never 0: NewNode makes it 5s
		return
	}
	if r := n.backedOff(peer); r != nil {
		prev = r.wait
	}
	wait := limit / 32
	if prev > 0 {
		wait = limit
		// Not 2*prev > limit, which overflows near the largest Duration.
		if prev <= limit/2 { //nomutant:conditionals-boundary at limit/2, 2*prev is limit, or 1ns less, which the jitter hides
			wait = 2 * prev
		}
	}
	// Up to a fifth shorter, so that nodes that lost the same peer do not
	// all dial it again at the same moment.
	jittered := wait - time.Duration(rand.Float64()*float64(wait)/5)
	n.record(peer).backoff = &redial{at: time.Now().Add(jittered), wait: wait, err: err, why: why}
}

// forget ends the backoff from peer, for Disconnect or Membership reporting
// the peer up. A dial under way that fails anyway starts none, since it began
// before the news. Called with n.mu held.
func (n *Node) forget(peer string) {
	if p := n.peers[peer]; p != nil {
		p.backoff = nil
		if p.dialing != nil {
			p.dialing.forgotten = true
		}
		n.prune(peer)
	}
}

// finishDial dials peer for d's waiters, judges the link it makes, and puts
// it out, or drops it and fails them.
func (n *Node) finishDial(peer string, d *dialOp) {
	l, err := n.dial(peer)
	var why string
	if err != nil {
		why = wireText(err.Error()) // outside n.mu: the Resolver's or an interceptor's error
	}
	refused, began := false, false
	n.mu.Lock()
	if err == nil {
		// Judged while the dial still holds the peer's senders back: links
		// with an older incarnation go before this one comes in.
		if err = n.admitOut(l.peer, l.session); err != nil {
			why, refused = err.Error(), true
		} else {
			err = n.overtook(l, d)
		}
	}
	n.record(peer).dialing = nil
	answers, cut := d.answers, d.cut
	d.answers, d.cut = nil, nil
	if err != nil {
		// A failure backs off the next dial, unless the node stopped, news of
		// the peer came during the dial (forget), or its link was dropped
		// for a session that ended as it dialed (errSessionEnded).
		backOff := n.phase != phaseStopped && !d.forgotten && err != errSessionEnded
		if backOff {
			n.failedDial(peer, err, why, 0)
		}
		err = &LinkError{Peer: peer, Err: err, Unsent: true}
	} else {
		// The answers go on l; or the node stopped, which closes every link.
		cut = nil
		began, err = n.putOut(l, answers)
	}
	n.prune(peer)
	n.mu.Unlock()
	// Answers that will not go: the peer waits for them over its links to
	// this node they answer, which are cut, as routeOrCut does. Not a link
	// that has replaced them since: its session is owed nothing.
	for _, in := range cut {
		in.abort(errors.Unwrap(err))
	}
	if err != nil {
		if l != nil {
			l.close(err) // outside n.mu, as every close
		}
		if refused {
			n.log.Warn("dialed an old incarnation", "peer", l.peer, "err", why)
		}
	} else {
		l.start()
		if began {
			n.linkUp(l.peer)
		}
		d.l = l
	}
	d.err = err
	close(d.done)
}

// overtook says what came during d, the dial that made l, that drops the
// link before anything is sent on it: Disconnect (errDisconnected), since the
// peer may have ended its side already, and what went over it would be lost
// unseen; or the end of the session l was opened in (errSessionEnded), which
// the peer may still hold, watches and all, so that the next dial opens the
// new one. Called with n.mu held.
func (n *Node) overtook(l *outLink, d *dialOp) error {
	switch {
	case d.disconnected:
		return errDisconnected
	case l.session < n.known(l.peer.Name).epochs:
		return errSessionEnded
	}
	return nil
}

// putOut makes l, a dial's link, the peer's outbound link, with answers, the
// replies and Downs dispatch made while it dialed, written first, and reports
// whether a session began with it. Once the node has stopped it puts nothing
// out (ErrNodeStopped). Either way the backoff the dial came after ends.
// Called with n.mu held.
func (n *Node) putOut(l *outLink, answers []*procv1.Envelope) (began bool, err error) {
	// A link that ends young doubles the wait this dial came after.
	if r := n.backedOff(l.peer.Name); r != nil {
		l.wait = r.wait
	}
	p := n.record(l.peer.Name)
	p.backoff = nil
	if n.phase == phaseStopped {
		return false, ErrNodeStopped
	}
	// Ahead of anything a sender queues once it sees the link. Replies and
	// Downs, which no bound refuses.
	for _, env := range answers {
		_ = l.send(env)
	}
	l.reconnects = p.dials
	p.dials++
	began = p.in == nil
	if began {
		p.announcing++
	}
	p.out = l
	return began, nil
}

func (n *Node) dial(peer string) (*outLink, error) {
	// Not derived from n.ctx: a dial that Stop overtakes completes and is
	// then discarded by finishDial, rather than failing half-way with a
	// misleading error. Stop waits for it.
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.DialTimeout)
	defer cancel()
	addr, err := n.cfg.Resolver.Resolve(ctx, peer)
	if err != nil {
		if ctx.Err() != nil {
			// The dial's deadline, not the caller's: do not wrap it.
			err = fmt.Errorf("proc: no address within DialTimeout (%v): %v", n.cfg.DialTimeout, err)
		}
		return nil, err
	}
	cc, err := grpc.NewClient(addr, n.dialOptions(peer)...)
	if err != nil {
		return nil, err
	}
	// The stream outlives n.ctx: processes exiting on Stop still need it to
	// deliver their Down{shutdown}. Stop closes it after they are gone.
	sctx, scancel := context.WithCancel(context.Background())
	n.mu.RLock()
	session := n.known(peer).epochs
	n.mu.RUnlock()
	sctx = metadata.AppendToOutgoingContext(sctx,
		mdNode, n.id.Name,
		mdIncarnation, strconv.FormatUint(n.id.Incarnation, 10),
		mdVersion, strconv.Itoa(protoVersion),
		mdSession, strconv.FormatUint(session, 10),
	)
	// Opening the stream waits for a connection, and the handshake for the
	// peer's Hello. Both wait on sctx, which outlives the dial, so the dial's
	// deadline ends them by cancelling it. Nothing else would: the wait for a
	// connection lasts gRPC's connect timeout (20s), or forever with
	// WaitForReady, and the wait for the Hello forever.
	stop := context.AfterFunc(ctx, unlabelled(scancel))
	// The link is proto whatever codec DialOptions choose for other calls.
	enc := &frameEncoder{self: n.id.Incarnation}
	stream, err := procv1.NewNodeClient(cc).Link(sctx,
		grpc.ForceCodecV2(frameCodec{enc}), grpc.CallContentSubtype(grpcproto.Name))
	var hello *procv1.Hello
	if err == nil {
		hello, err = handshake(peer, stream)
	}
	if err == nil {
		enc.to = hello.GetIncarnation() // before the writer starts
	}
	if !stop() {
		// The deadline passed and cancelled the stream, whatever the dial
		// got to. What gRPC reported stays in the message: a wait for a
		// connection that WaitForReady kept through failed connects says
		// why they failed.
		what := "connection"
		if stream != nil {
			what = "Hello"
		}
		msg := fmt.Sprintf("proc: no %s within DialTimeout (%v)", what, n.cfg.DialTimeout)
		if err != nil {
			msg += ": " + status.Convert(err).Message()
		}
		err = errors.New(msg)
	}
	if err != nil {
		scancel()
		_ = cc.Close()
		return nil, err
	}
	l := &outLink{
		node:        n,
		established: time.Now(),
		peer:        NodeID{Name: peer, Incarnation: hello.GetIncarnation()},
		session:     hello.GetSession(),
		cc:          cc,
		stream:      stream,
		cancel:      scancel,
		q:           newLinkQueue(),
		done:        make(chan struct{}),
		written:     make(chan struct{}),
	}
	return l, nil
}

// handshake waits for the server's Hello and checks it names the peer we
// meant to reach. The dial's deadline ends the wait by cancelling the stream.
func handshake(peer string, stream grpc.BidiStreamingClient[procv1.Frame, procv1.Frame]) (*procv1.Hello, error) {
	f, err := stream.Recv()
	if err != nil {
		return nil, err
	}
	var h *procv1.Hello
	if envs := f.GetEnvelopes(); len(envs) == 1 && envs[0].GetKind() == procv1.Kind_KIND_HELLO {
		h = envs[0].GetHello()
	}
	if h == nil {
		return nil, errors.New("proc: handshake: expected Hello")
	}
	if h.GetVersion() != protoVersion {
		return nil, fmt.Errorf("proc: handshake: peer speaks protocol %d, this node %d", h.GetVersion(), protoVersion)
	}
	if h.GetNode() != peer {
		return nil, fmt.Errorf("proc: handshake: dialed %q but reached %q", peer, h.GetNode())
	}
	if h.GetSession() > maxSessions {
		return nil, fmt.Errorf("proc: handshake: peer counts %d ended sessions, more than a node can", h.GetSession())
	}
	return h, nil
}
