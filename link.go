package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Protocol version carried in the handshake. Bumped on incompatible change.
const protoVersion = 1

// maxFrame is how large a Frame the writer builds, at most, from many
// envelopes; one larger than that goes alone.
const maxFrame = 1 << 20

// frameOverhead is what a Frame adds around one envelope, its tag and
// length, with room for the field set after the size is checked: a call's
// timeout, once its link is known, or the process a reply names.
const frameOverhead = 32

// maxText is how long a process name, or a reason sent to a peer, may be.
const maxText = 16 << 10

// maxSessions is the most ended sessions a handshake may count. No node
// ends that many, and a count taken from a peer is then counted on without
// wrapping (see supersede).
const maxSessions = math.MaxUint64 / 2

// minMessageSize is the least Config.MaxMessageSize, which an envelope with
// a name and a reason of maxText each fits well within.
const minMessageSize = 64 << 10

const (
	mdNode        = "braid-node"
	mdIncarnation = "braid-incarnation"
	mdVersion     = "braid-version"
	mdSession     = "braid-session" // the dialer's count of ended sessions (see supersede)
)

// Topology: a node opens one Link stream to each peer it sends to and only
// writes on it; it only reads from streams peers opened to it. Two streams per
// active pair, but no simultaneous-dial tie-breaking, and one writer per
// (node -> node) direction keeps per-sender ordering, as in Erlang.

type linkStats struct {
	messages, bytes atomic.Uint64
	established     time.Time
	reconnects      uint64
}

// fill reports a link that is up: a link leaves n.out or n.in, under n.mu,
// before it closes, and Info reads only those.
func (s *linkStats) fill(li *LinkInfo) {
	li.State = LinkUp
	li.EstablishedAt = s.established
	li.Reconnects = s.reconnects
	li.Messages = s.messages.Load()
	li.Bytes = s.bytes.Load()
}

// ---------- outbound ----------

type outLink struct {
	node    *Node
	peer    NodeID
	cc      *grpc.ClientConn
	stream  grpc.BidiStreamingClient[procv1.Frame, procv1.Frame]
	cancel  context.CancelFunc
	q       *queue[*procv1.Envelope]
	done    chan struct{}
	once    sync.Once
	closing atomic.Bool
	// session is the peer's count of ended sessions, from its Hello (see
	// supersede); wait, the backoff the dial came after (see outLost).
	session uint64
	wait    time.Duration
	linkStats
}

// send queues env for the writer. A message or a call is refused while the
// link holds as much as Config.MaxQueued and MaxQueuedBytes allow; the rest
// is queued regardless.
func (l *outLink) send(env *procv1.Envelope) error {
	var limit bound
	if k := env.GetKind(); k == procv1.Kind_KIND_SEND || k == procv1.Kind_KIND_CALL {
		limit = l.node.linkBound
	}
	ok, full := l.q.offer(env, int64(bodySize(env)), limit)
	switch {
	case ok:
		return nil
	case full:
		return &LinkError{Peer: l.peer.Name, Err: ErrLinkBusy, Unsent: true}
	}
	return &LinkError{Peer: l.peer.Name, Err: ErrNoConnection, Unsent: true}
}

func (l *outLink) info() LinkInfo {
	li := LinkInfo{Peer: l.peer, Outbound: true}
	li.Queued, li.QueuedBytes = l.q.holding()
	l.fill(&li)
	return li
}

func (l *outLink) start() {
	n := l.node
	go unlabelled(l.writeLoop)()
	go unlabelled(func() {
		// The server never sends after Hello; Recv returning is the close signal.
		_, err := l.stream.Recv()
		if errors.Is(err, io.EOF) {
			err = nil
		}
		n.outLost(l, err)
	})()
}

func (l *outLink) writeLoop() {
	n := l.node
	for {
		select {
		case <-l.q.notify:
		case <-l.done:
			return
		}
		// Everything queued since the last write goes out together: under
		// load, many envelopes share one gRPC message.
		batch := l.q.drain()
		for len(batch) > 0 {
			k, body := frameOf(batch, min(maxFrame, n.cfg.MaxMessageSize))
			err := l.stream.Send(&procv1.Frame{Envelopes: batch[:k]})
			// Written or lost, the frame is off the link's hands: room for
			// more (Config.MaxQueued).
			l.q.release(int64(k), int64(body))
			if err != nil {
				// The frame may have gone out before the stream broke: its
				// messages are dead letters, and its calls fail with the
				// peer, as possibly handled. The rest of the batch never
				// went: back on the queue, where closing the link fails its
				// calls as unsent.
				n.lost(l.peer.Name, batch[:k], nil)
				if !l.q.putBack(batch[k:]) {
					n.lost(l.peer.Name, batch[k:], err) // the link has closed meanwhile
				}
				// EOF says only that the stream has ended: the reader's Recv
				// says how, cleanly or with the peer's status, and loses the link.
				if !errors.Is(err, io.EOF) {
					n.outLost(l, err)
				}
				return
			}
			l.messages.Add(uint64(k))
			l.bytes.Add(uint64(body))
			batch = batch[k:]
		}
		// Sealed as it half-closes: a send that comes later fails at once, as
		// unsent, rather than wait in a queue nothing will write.
		if l.closing.Load() && l.q.sealIfEmpty() {
			_ = l.stream.CloseSend()
			return
		}
	}
}

// shutdown starts flushing what is queued, after which the writer
// half-closes the stream. finish then waits for the peer to end it, so that
// nothing sent is lost to a cancel racing with the data: the stream's reader
// then closes the link (outLost). Stop starts every link's shutdown before it
// waits for any: a peer that never ends its stream costs the others nothing.
func (l *outLink) shutdown() {
	l.closing.Store(true)
	select {
	case l.q.notify <- struct{}{}:
	default:
	}
}

// finish reports whether ctx cut the flush short.
func (l *outLink) finish(ctx context.Context) (cut bool) {
	select {
	case <-l.done:
	case <-ctx.Done():
		cut = true
	}
	l.close(ErrNodeStopped)
	return cut
}

func (l *outLink) close(err error) {
	l.once.Do(func() {
		close(l.done)
		// What is still queued was never written: its messages are dead
		// letters, and its calls fail now, as unsent.
		cause := err
		if cause == nil {
			cause = ErrNoConnection
		}
		l.node.lost(l.peer.Name, l.q.close(), cause)
		l.cancel()
		_ = l.cc.Close()
	})
}

// lost handles envelopes a link to peer failed to write. Their messages
// are dead letters (ReasonNoConnection). If unsent is set, the envelopes
// surely never left, and a call among them fails at once with it, as a
// LinkError that says so; otherwise its call fails when the peer is
// declared down, as one that may have been handled. The other envelopes are
// left alone: the peer learns of a lost reply or Down when its link from
// this node ends, a lost monitor fires when this node declares the peer
// down, and a lost exit is lost, as in Erlang.
func (n *Node) lost(peer string, envs []*procv1.Envelope, unsent error) {
	for _, env := range envs {
		kind := env.GetKind()
		if kind != procv1.Kind_KIND_SEND && kind != procv1.Kind_KIND_CALL {
			continue
		}
		body, _ := decodeBody(env)
		from := PID{Node: n.id.Name, Incarnation: env.GetFromIncarnation(), ID: env.GetFromId()}
		to := PID{Node: peer, Incarnation: env.GetToIncarnation(), ID: env.GetToId()}
		n.deadLetter(from, to, body, ReasonNoConnection)
		// Counted before failCall, as deliver does before replying: a caller
		// woken here sees its dead letter.
		if kind == procv1.Kind_KIND_CALL && unsent != nil {
			n.failCall(env.GetRef(), &LinkError{Peer: peer, Err: unsent, Unsent: true})
		}
	}
}

// failCall ends a pending call with err, unless it has ended already.
func (n *Node) failCall(ref uint64, err error) {
	if pc := n.takePending(ref); pc != nil {
		pc.ch <- callResult{err: err}
	}
}

// outTo returns the link to peer, or nil if there is none. The caller holds
// n.mu, shared or not.
func (n *Node) outTo(peer string) (*outLink, error) {
	if n.stopped {
		return nil, ErrNodeStopped
	}
	return n.out[peer], nil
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
	// under way, written first once the link is up, and cut the inbound
	// links they answer, to be cut if they cannot go; guarded by n.mu.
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
	if !validName(peer) {
		return nil, errors.New("proc: the destination node is not valid UTF-8, or is over 16 KiB")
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
	d := n.dialing[peer]
	// While dials to peer fail, sends fail at once rather than wait for one.
	// The first send after the wait starts the next dial, and waits for it
	// alone: a hung peer then holds one sender at a time, not all of them.
	if r := n.backedOff(peer); r != nil && (d != nil || time.Now().Before(r.at)) {
		next := "the next dial is under way"
		if d == nil {
			next = fmt.Sprintf("next dial in %v", max(time.Until(r.at), time.Millisecond).Round(time.Millisecond))
		}
		return nil, &LinkError{Peer: peer, Err: fmt.Errorf("dialing it failed, %s: %w", next, r.err), Unsent: true}
	}
	if d == nil {
		d = &dialOp{done: make(chan struct{})}
		n.dialing[peer] = d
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

// backedOff returns peer's backoff, or nil. One whose wait ended more than
// DialBackoff ago is forgotten: nothing has been sent to the peer for that
// long, so its next failure starts the doubling afresh. Called with n.mu held.
func (n *Node) backedOff(peer string) *redial {
	r := n.backoff[peer]
	if r != nil && time.Since(r.at) > n.cfg.DialBackoff {
		delete(n.backoff, peer)
		return nil
	}
	return r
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
	n.backoff[peer] = &redial{at: time.Now().Add(jittered), wait: wait, err: err, why: why}
}

// forget ends the backoff from peer, for Disconnect or Membership reporting
// the peer up. A dial under way that fails anyway starts none, since it began
// before the news. Called with n.mu held.
func (n *Node) forget(peer string) {
	delete(n.backoff, peer)
	if d := n.dialing[peer]; d != nil {
		d.forgotten = true
	}
}

// finishDial dials peer for d's waiters and installs the link.
func (n *Node) finishDial(peer string, d *dialOp) {
	l, err := n.dial(peer)
	var why string
	if err != nil {
		why = wireText(err.Error()) // outside n.mu: the Resolver's or an interceptor's error
	}
	var discard *outLink
	refused, began := false, false
	n.mu.Lock()
	if err == nil {
		// Judged while the dial still holds the peer's senders back: links
		// with an older incarnation go before this one comes in.
		if err = n.admit(l.peer, l.session); err != nil {
			discard, l, why, refused = l, nil, err.Error(), true
		} else if d.disconnected {
			// Disconnect drops this link too, before anything is sent on
			// it: the peer may have ended its side already, and what went
			// over it would be lost unseen.
			discard, l, err = l, nil, errDisconnected
		} else if l.session < n.epochs[peer] {
			// This node ended its session with the peer while it dialed:
			// the link was opened in that session, which the peer may still
			// hold, watches and all. The next dial opens the new one.
			discard, l, err = l, nil, errSessionEnded
		}
	}
	delete(n.dialing, peer)
	answers, cut := d.answers, d.cut
	d.answers, d.cut = nil, nil
	if err != nil {
		if !n.stopped && !d.forgotten && err != errSessionEnded {
			n.failedDial(peer, err, why, 0)
		}
		err = &LinkError{Peer: peer, Err: err, Unsent: true}
	} else {
		// A link that ends young doubles the wait this dial came after.
		if r := n.backedOff(peer); r != nil {
			l.wait = r.wait
		}
		delete(n.backoff, peer)
		if n.stopped {
			discard, l, err = l, nil, ErrNodeStopped
		} else {
			// Ahead of anything a sender queues once it sees the link.
			// Replies and Downs, which no bound refuses.
			for _, env := range answers {
				_ = l.send(env)
			}
			l.reconnects = n.dials[peer]
			n.dials[peer]++
			began = n.in[peer] == nil
			if began {
				n.announcing[peer]++
			}
			n.out[peer] = l
		}
	}
	// Answers that will not go: the peer waits for them over its links to
	// this node they answer, which are cut, as routeOrCut does. Not a link
	// that has replaced them since: its session is owed nothing.
	if _, ok := errors.AsType[*LinkError](err); !ok {
		cut = nil
	}
	n.mu.Unlock()
	for _, in := range cut {
		in.abort(errors.Unwrap(err))
	}
	if discard != nil {
		discard.close(err) // outside n.mu, as every close
	}
	if refused {
		n.log.Warn("dialed an old incarnation", "peer", discard.peer, "err", why)
	}
	if err == nil {
		l.start()
	}
	if began {
		n.linkUp(l.peer)
	}
	d.l, d.err = l, err
	close(d.done)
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
	session := n.epochs[peer]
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
	stream, err := procv1.NewNodeClient(cc).Link(sctx)
	var hello *procv1.Hello
	if err == nil {
		hello, err = handshake(peer, stream)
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
		q:           newQueue[*procv1.Envelope](false),
		done:        make(chan struct{}),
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

// ---------- inbound ----------

// helloNo is the order of an inbound link's Hello among this node's, and
// the peer's incarnation.
type helloNo struct{ incarnation, n uint64 }

type inLink struct {
	peer   NodeID
	policy Policy // from Config.Admit; nil lets everything through
	// done is closed when the link ends from this side: closed (why is nil),
	// or cut, when this node cannot route a reply or a Down back to the peer
	// (routeOrCut; why says why).
	done chan struct{}
	once sync.Once
	why  error
	// mu is held while a frame is dispatched and while the link closes, so
	// nothing is dispatched after close returns: a Down{noconnection} that
	// follows a close is never overtaken by a message from the same link.
	mu      sync.Mutex
	stopped bool
	linkStats
}

func (l *inLink) info() LinkInfo {
	li := LinkInfo{Peer: l.peer, Outbound: false}
	l.fill(&li)
	return li
}

func (l *inLink) end(why error) {
	l.once.Do(func() {
		l.why = why
		close(l.done)
	})
}

// abort ends the link from its handler, which tells the peer why. It takes
// no lock, so it may run while the link dispatches a frame.
func (l *inLink) abort(err error) { l.end(err) }

func (l *inLink) close() {
	l.mu.Lock()
	l.stopped = true
	l.mu.Unlock()
	l.end(nil)
}

// deliver dispatches a frame's envelopes in order, unless the link has
// closed; it reports whether it did.
func (l *inLink) deliver(n *Node, f *procv1.Frame) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return false
	}
	for _, env := range f.GetEnvelopes() {
		n.dispatch(l, l.peer.Name, l.policy, env)
	}
	body := 0
	for _, env := range f.GetEnvelopes() {
		body += bodySize(env)
	}
	l.messages.Add(uint64(len(f.GetEnvelopes())))
	l.bytes.Add(uint64(body))
	return true
}

// frameOf says how many leading envelopes of batch fit in one frame of at
// most budget bytes (at least one) and how many message-body bytes they
// carry.
func frameOf(batch []*procv1.Envelope, budget int) (n, body int) {
	size := 0
	for i, env := range batch {
		est := proto.Size(env) + frameOverhead
		if i > 0 && size+est > budget {
			return i, body
		}
		size += est
		body += bodySize(env)
	}
	return len(batch), body
}

func bodySize(env *procv1.Envelope) int { return len(env.GetBody()) }

// serveLink is the server side of a link: the peer's stream of frames to
// this node.
func (n *Node) serveLink(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Frame]) error {
	ctx := stream.Context()
	md, _ := metadata.FromIncomingContext(ctx)
	peer := NodeID{Name: first(md, mdNode)}
	peer.Incarnation, _ = strconv.ParseUint(first(md, mdIncarnation), 10, 64)
	version, _ := strconv.Atoi(first(md, mdVersion))
	session, _ := strconv.ParseUint(first(md, mdSession), 10, 64)
	switch {
	case version != protoVersion:
		return status.Errorf(codes.FailedPrecondition, "proc: protocol version %d, this node speaks %d", version, protoVersion)
	case peer.Name == "" || peer.Name == n.id.Name || !validName(peer.Name):
		return status.Errorf(codes.InvalidArgument, "proc: bad node name %q", wireText(peer.Name))
	case session > maxSessions:
		return status.Errorf(codes.InvalidArgument, "proc: peer counts %d ended sessions, more than a node can", session)
	}
	pol, err := n.cfg.Admit(ctx, peer)
	if err != nil {
		n.log.Warn("rejected peer", "peer", peer, "err", err)
		return status.Errorf(codes.PermissionDenied, "proc: %v", err)
	}
	// Refused before the Hello, so that the peer's dial fails, and backs off.
	// The Hello counts the sessions ended as the link will go in: the
	// peer's count if it is larger, which this node takes (see supersede).
	n.mu.RLock()
	err = n.stale(peer)
	ours := n.epochs[peer.Name]
	if peer.Incarnation > n.newest[peer.Name] {
		ours = 0 // a new incarnation counts from 0
	}
	n.mu.RUnlock()
	if err != nil {
		return n.refuse(peer, err)
	}
	no, hello := helloNo{incarnation: peer.Incarnation, n: n.hellos.Add(1)}, max(ours, session)
	if err := stream.Send(&procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_HELLO, Hello: &procv1.Hello{
		Node: n.id.Name, Incarnation: n.id.Incarnation, Version: protoVersion, Session: hello,
	}}}}); err != nil {
		return err
	}

	l := &inLink{peer: peer, policy: pol, done: make(chan struct{}), established: time.Now()}
	// A new stream from a peer we already have one from means the peer lost
	// its session with us (it restarted, or its side broke): the old one ends
	// first, as do links with an older incarnation. The new link goes in only
	// once no change to the peer's links is under way, so the old session's
	// Downs are queued, and its end announced, before anything from the new
	// one.
	n.mu.Lock()
	for {
		if n.stopped {
			n.mu.Unlock()
			return status.Error(codes.Unavailable, ErrNodeStopped.Error())
		}
		if n.settling[peer.Name] > 0 {
			n.settled.Wait()
			continue
		}
		if last := n.lastIn[peer.Name]; last.incarnation == no.incarnation && last.n > no.n && n.stale(peer) == nil { //nomutant:conditionals-boundary Hello numbers are unique: last.n is never no.n
			// Given up for the later link: unread, and in a session still on,
			// perhaps waited on, as a link that broke would be.
			var out *outLink
			var in *inLink
			if n.in[peer.Name] != nil && n.epochs[peer.Name] == hello {
				out, in = n.takeLinks(peer.Name)
			}
			n.mu.Unlock()
			if in != nil {
				n.log.Warn("a link the peer gave up came after its next one; ending the session", "peer", peer)
				n.linksLost(out, in, errUnread)
			} else {
				n.log.Debug("refused a link the peer gave up", "peer", peer)
			}
			return status.Error(codes.Aborted, "proc: a later link from this peer went in")
		}
		dropped, err := n.supersede(peer, session, true)
		if err != nil { // a newer incarnation came up since the Hello
			n.mu.Unlock()
			return n.refuse(peer, err)
		}
		if !dropped {
			break
		}
	}
	began := n.out[peer.Name] == nil
	if began {
		n.announcing[peer.Name]++
	}
	n.in[peer.Name], n.lastIn[peer.Name] = l, no
	n.settling[peer.Name]++ // until it is announced
	// The peer reached this node, which shows it is up, not that this node
	// can reach it: the next send dials it at once, and the wait keeps
	// doubling if that fails too.
	if r := n.backoff[peer.Name]; r != nil {
		n.backoff[peer.Name] = &redial{at: time.Now(), wait: r.wait, err: r.err, why: r.why}
	}
	n.mu.Unlock()
	func() {
		defer n.settle(peer.Name) // even if a hook panics and an interceptor recovers
		if began {
			n.linkUp(peer)
		}
	}()

	// Recv cannot be interrupted, so it runs on its own goroutine, which also
	// dispatches what it reads (no hop through a channel), and the handler
	// can return when the link is closed from this side. The stream's own
	// context is deliberately not selected on: it reads until Recv fails, so
	// a stream the peer half-closes ends with EOF after every frame; one the
	// peer cancels may lose frames gRPC had already buffered.
	errs := make(chan error, 1)
	go unlabelled(func() {
		for {
			f, err := stream.Recv()
			if err != nil {
				errs <- err
				return
			}
			if !l.deliver(n, f) {
				return
			}
		}
	})()
	select {
	case err = <-errs:
	case <-l.done:
		if l.why != nil {
			n.inLost(l, l.why)
			return status.Errorf(codes.Unavailable, "proc: %s cannot reach %s back: %v", n.id.Name, peer.Name, l.why)
		}
		err = errors.New("closed")
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	n.inLost(l, err)
	return nil
}

// refuse turns away a link from an old incarnation of a node.
func (n *Node) refuse(peer NodeID, err error) error {
	n.log.Warn("refused a link from an old incarnation", "peer", peer, "err", err)
	return status.Error(codes.FailedPrecondition, err.Error())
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
// again before this node saw its link from it end, says so in its Hello (see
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
	if down {
		n.epochs[peer]++
		n.settling[peer]++
	}
	n.mu.Unlock()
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
	defer n.settle(id.Name)
	if out != nil {
		out.close(err)
	}
	if in != nil {
		in.close()
	}
	n.peerDown(id, err)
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

func first(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}
