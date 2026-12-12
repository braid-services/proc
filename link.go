package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// protoVersion goes in the handshake's metadata, and a server refuses a
// dialer of another version. Any change to what peers send each other bumps
// it (I27).
const protoVersion = 3

// maxFrame is how large a Frame the writer builds, at most, from many
// envelopes; one larger than that goes alone. A frame holds at most
// poolEnvelopes, as many as the pools keep.
const maxFrame = 1 << 20

// frameOverhead bounds what an envelope takes on the wire beyond its size
// as protobuf encodes it: its tag and length, and the two fields set after
// the size is checked, a call's timeout, once its link is known, and its
// body_type (see frameEncoder).
const frameOverhead = 32

// maxSessions is the most ended sessions a handshake may count. No node
// ends that many, and a count taken from a peer is then counted on without
// wrapping (see supersede).
//
//nomutant:arithmetic-base MaxUint64 * 2 overflows, which does not compile
const maxSessions = math.MaxUint64 / 2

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

// fill reports a link that is up: a link leaves its peerState, under n.mu,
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
	stream  grpc.BidiStreamingClient[procv1.Frame, procv1.Hello]
	cancel  context.CancelFunc
	enc     *frameEncoder // the stream's codec's
	q       *linkQueue
	done    chan struct{}
	once    sync.Once
	closing atomic.Bool
	// session is the peer's count of ended sessions, from its Hello (see
	// supersede); wait, the backoff the dial came after (see outLost).
	session uint64
	wait    time.Duration
	// written is closed once the writer has reported what it failed to
	// write, its last hook (see quiet); nil for a link with no writer.
	written chan struct{}
	linkStats
}

// send queues env for the writer, if the link reaches its target. A message
// or a call is refused while the link holds as much as Config.MaxQueued and
// MaxQueuedBytes allow; the rest is queued regardless.
func (l *outLink) send(env *outEnv) error {
	if err := l.reaches(env); err != nil {
		return err
	}
	var limit bound
	if k := env.GetKind(); k == procv1.Kind_KIND_SEND || k == procv1.Kind_KIND_CALL {
		limit = l.node.linkBound
	}
	ok, full := l.q.offer(env, int64(len(env.GetBody())), limit)
	switch {
	case ok:
		return nil
	case full:
		return &LinkError{Peer: l.peer.Name, Err: ErrLinkBusy, Unsent: true}
	}
	return &LinkError{Peer: l.peer.Name, Err: ErrNoConnection, Unsent: true}
}

// reaches says why env must not go on l, which reaches one incarnation of
// the peer: the envelope does not say which its target is of, so the process
// with that ID there, or the call with that ref, would take it for its own
// (I22). One of an earlier incarnation is gone (ErrNoProc); one of a later
// may run, on a node l does not reach.
func (l *outLink) reaches(env *outEnv) error {
	switch {
	case env.GetToName() != "" || env.incarnation == l.peer.Incarnation:
		return nil
	case env.incarnation < l.peer.Incarnation: //nomutant:conditionals-boundary an equal one is sent above
		return ErrNoProc
	}
	err := fmt.Errorf("%w with incarnation %d: the link reaches %v", ErrNoConnection, env.incarnation, l.peer)
	return &LinkError{Peer: l.peer.Name, Err: err, Unsent: true}
}

// targetGone reports whether err is what reaches says of an earlier
// incarnation, and not a dial's that wraps ErrNoProc, as a Resolver's may.
func targetGone(err error) bool { return err == ErrNoProc }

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
	wrote := sync.OnceFunc(func() {
		if l.written != nil {
			close(l.written)
		}
	})
	defer wrote()
	for {
		select {
		case <-l.q.notify:
		case <-l.done:
			return
		}
		// Everything queued since the last write goes out together: under
		// load, many envelopes share one gRPC message.
		batch := l.q.drain()
		if err := l.write(batch); err != nil {
			wrote() // what it failed to write is reported: quiet need wait no more
			// EOF says only that the stream has ended: the reader's Recv
			// says how, cleanly or with the peer's status, and loses the link.
			if !errors.Is(err, io.EOF) {
				l.node.outLost(l, err)
			}
			return
		}
		l.q.recycle(batch)
		// Sealed as it half-closes: a send that comes later fails at once, as
		// unsent, rather than wait in a queue nothing will write.
		if l.closing.Load() && l.q.sealIfEmpty() {
			_ = l.stream.CloseSend()
			return
		}
	}
}

// write sends batch, in as many frames as it takes, and returns why the
// stream broke, if it did. The frame it was sending then may have gone out
// before the stream broke: its messages are dead letters, and its calls
// fail with the peer, as possibly handled. The rest of the batch never
// went: back on the queue, where closing the link fails its calls as
// unsent.
func (l *outLink) write(batch []*outEnv) error {
	n := l.node
	for len(batch) > 0 {
		f, body := l.enc.frame(batch, min(maxFrame, n.cfg.MaxMessageSize))
		k := len(f.GetEnvelopes())
		err := l.stream.Send(f)
		l.enc.written()
		// Written or lost, the frame is off the link's hands: room for more
		// (Config.MaxQueued).
		l.q.release(int64(k), int64(body))
		if err != nil {
			n.lost(l.peer.Name, batch[:k], nil)
			if !l.q.putBack(batch[k:]) {
				n.lost(l.peer.Name, batch[k:], err) // the link has closed meanwhile
			}
			return err
		}
		l.messages.Add(uint64(k))
		l.bytes.Add(uint64(body))
		batch = batch[k:]
	}
	return nil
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

// finish waits for the flush, then closes the link and waits for its writer
// (see quiet), each until ctx is done.
func (l *outLink) finish(ctx context.Context) {
	select {
	case <-l.done:
	case <-ctx.Done():
	}
	l.close(ErrNodeStopped)
	if l.written == nil {
		return
	}
	select {
	case <-l.written:
	case <-ctx.Done():
	}
}

// quiet waits, once the link is closed, for its writer to have reported
// what it failed to write: a Send that the close cut short ends in dead
// letters, which Stop waits for (I11), through closed or finish. The close
// cancels the stream, so the writer is not held for long.
func (l *outLink) quiet() {
	if l.written != nil {
		<-l.written
	}
}

func (l *outLink) close(err error) {
	l.once.Do(func() {
		close(l.done)
		// What is still queued was never written: its messages are dead
		// letters, and its calls fail now, as unsent.
		l.node.lost(l.peer.Name, l.q.close(), cmp.Or(err, ErrNoConnection))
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
func (n *Node) lost(peer string, envs []*outEnv, unsent error) {
	for _, env := range envs {
		kind := env.GetKind()
		if kind != procv1.Kind_KIND_SEND && kind != procv1.Kind_KIND_CALL {
			continue
		}
		body, _ := decodeBody(env.GetBody(), bodyTypeOf(env.typeName))
		from := PID{Node: n.id.Name, Incarnation: n.id.Incarnation, ID: env.GetFromId()}
		to := PID{Node: peer, Incarnation: env.incarnation, ID: env.GetToId()}
		n.deadLetter(from, to, body, ReasonNoConnection)
		// Counted before failCall, as deliver does before replying: a caller
		// woken here sees its dead letter.
		if kind == procv1.Kind_KIND_CALL && unsent != nil {
			n.failCall(env.GetRef(), &LinkError{Peer: peer, Err: unsent, Unsent: true})
		}
	}
}

// ---------- inbound ----------

// helloNo is the order of an inbound link's Hello among this node's, and
// the peer's incarnation.
type helloNo struct{ incarnation, n uint64 }

// before reports whether h's Hello came before o's, both to links from the
// same incarnation of the peer.
func (h helloNo) before(o helloNo) bool {
	return h.incarnation == o.incarnation && h.n < o.n //nomutant:conditionals-boundary Hello numbers are unique: h.n is never o.n
}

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
	in    frameIn // only the reader touches it
	wakes wakes   // the processes a frame queued to; only the reader touches them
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

// deliver dispatches a frame's envelopes, whose bodies are of types, in
// order, unless the link has closed; it reports whether it did.
func (l *inLink) deliver(n *Node, envs []*procv1.Envelope, types []bodyType) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return false
	}
	body := 0
	for i, env := range envs {
		n.dispatch(l, l.peer, l.policy, env, types[i], &l.wakes)
		body += len(env.GetBody())
	}
	l.wakes.signal()
	l.messages.Add(uint64(len(envs)))
	l.bytes.Add(uint64(body))
	return true
}

// admit is Config.Admit's decision on peer; with no Admit, a refusal.
func (n *Node) admit(ctx context.Context, peer NodeID) (Policy, error) {
	if n.cfg.Admit == nil {
		return nil, fmt.Errorf("node %q admits no peer: its Config.Admit is unset", n.id.Name)
	}
	return n.cfg.Admit(ctx, peer)
}

// serveLink is the server side of a link: the peer's stream of frames to
// this node. It checks who dialed, answers with a Hello, puts the link in
// once its turn comes, and reads it until it ends.
func (n *Node) serveLink(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Hello]) error {
	ctx := stream.Context()
	peer, session, err := n.dialerOf(ctx)
	if err != nil {
		return err
	}
	pol, err := n.admit(ctx, peer)
	if err != nil {
		n.log.Warn("rejected peer", "peer", peer, "err", err)
		return status.Errorf(codes.PermissionDenied, "proc: %v", err)
	}
	hello, err := n.helloSession(peer, session)
	if err != nil {
		return n.refuse(peer, err)
	}
	no := helloNo{incarnation: peer.Incarnation, n: n.hellos.Add(1)}
	if err := stream.Send(&procv1.Hello{
		Node: n.id.Name, Incarnation: n.id.Incarnation, Session: hello,
	}); err != nil {
		return err
	}
	l := &inLink{peer: peer, policy: pol, done: make(chan struct{}), established: time.Now()}
	if err := n.installIn(l, no, session, hello); err != nil {
		return err
	}
	return n.readFrames(stream, l)
}

// dialerOf reads who dialed, and its count of ended sessions, from the
// stream's metadata (see dial), and checks them.
func (n *Node) dialerOf(ctx context.Context) (peer NodeID, session uint64, err error) {
	md, _ := metadata.FromIncomingContext(ctx)
	peer = NodeID{Name: first(md, mdNode)}
	peer.Incarnation, _ = strconv.ParseUint(first(md, mdIncarnation), 10, 64)
	version, _ := strconv.Atoi(first(md, mdVersion))
	session, _ = strconv.ParseUint(first(md, mdSession), 10, 64)
	switch {
	case version != protoVersion:
		err = status.Errorf(codes.FailedPrecondition, "proc: protocol version %d, this node speaks %d", version, protoVersion)
	case peer.Name == "" || peer.Name == n.id.Name || !validNode(peer.Name):
		err = status.Errorf(codes.InvalidArgument, "proc: bad node name %q", wireText(peer.Name))
	case session > maxSessions:
		err = status.Errorf(codes.InvalidArgument, "proc: peer counts %d ended sessions, more than a node can", session)
	}
	return peer, session, err
}

// helloSession is the count of ended sessions the Hello to peer says, those
// ended as its link will go in: the larger of the peer's (session) and this
// node's, which it takes as 0 for an incarnation it has not met; this node
// takes the peer's if it is larger (see supersede). It refuses a stale
// incarnation before the Hello, so that the peer's dial fails, and backs off.
func (n *Node) helloSession(peer NodeID, session uint64) (uint64, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if err := n.stale(peer); err != nil {
		return 0, err
	}
	p := n.known(peer.Name)
	ours := p.epochs
	if peer.Incarnation > p.newest {
		ours = 0 // a new incarnation counts from 0
	}
	return max(ours, session), nil
}

// installIn puts l in as its peer's inbound link once admitIn lets it, and
// announces the session it begins, if it begins one. A new link from a peer
// that has one in already means the peer lost its session with this node (it
// restarted, or its side broke): the old one ends first (supersede), and the
// new link goes in only once that end is carried out, so that the old
// session's Downs are queued, and its end announced, before anything from
// the new one.
func (n *Node) installIn(l *inLink, no helloNo, session, hello uint64) error {
	peer := l.peer
	n.mu.Lock()
	err := n.admitIn(peer, no, session)
	if errors.Is(err, errGivenUp) {
		// Unread, and in a session still on, perhaps waited on, as a link
		// that broke would be: that session ends.
		var out *outLink
		var in *inLink
		if p := n.known(peer.Name); p.in != nil && p.epochs == hello {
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
	began := false
	if err == nil {
		began = n.putIn(l, no)
	}
	n.mu.Unlock()
	switch {
	case errors.Is(err, ErrNodeStopped):
		return status.Error(codes.Unavailable, ErrNodeStopped.Error())
	case err != nil: // a newer incarnation came up since the Hello
		return n.refuse(peer, err)
	}
	func() {
		defer n.settle(peer.Name) // even if a hook panics and an interceptor recovers
		if began {
			n.linkUp(peer)
		}
	}()
	return nil
}

// putIn makes l its peer's inbound link, numbered no, and reports whether it
// begins a session, which the caller then announces: with no outbound link,
// none was on. Called with n.mu held, not shared.
func (n *Node) putIn(l *inLink, no helloNo) (began bool) {
	p := n.record(l.peer.Name)
	began = p.out == nil
	if began {
		p.announcing++
	}
	p.in, p.lastIn = l, no
	p.settling++ // until it is announced
	// The peer reached this node, which shows it is up, not that this node
	// can reach it: the next send dials it at once, and the wait keeps
	// doubling if that fails too.
	if r := p.backoff; r != nil {
		p.backoff = &redial{at: time.Now(), wait: r.wait, err: r.err, why: r.why}
	}
	return began
}

// readFrames reads l's stream, dispatching each frame, until the peer ends
// it or this node closes or cuts the link. A read cannot be interrupted, so it
// runs on its own goroutine, which also dispatches what it reads (no hop
// through a channel), and the handler can return when the link is closed
// from this side. The stream's own context is deliberately not selected on:
// it reads until a read fails, so a stream the peer half-closes ends with EOF
// after every frame; one the peer cancels may lose frames gRPC had already
// buffered.
func (n *Node) readFrames(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Hello], l *inLink) error {
	errs := make(chan error, 1)
	go unlabelled(func() {
		for {
			ok, err := n.readFrame(stream, l)
			l.in.Reset() // a link holds nothing of a frame it read
			if err != nil {
				errs <- err
			}
			if !ok {
				return
			}
		}
	})()
	var err error
	select {
	case err = <-errs:
	case <-l.done:
		if l.why != nil {
			n.inLost(l, l.why)
			return status.Errorf(codes.Unavailable, "proc: %s cannot reach %s back: %v", n.id.Name, l.peer.Name, l.why)
		}
		err = errors.New("closed")
	}
	if errors.Is(err, io.EOF) {
		err = nil
	}
	n.inLost(l, err)
	return nil
}

// readFrame reads a frame of l's into l.in and dispatches it. It returns
// false when the link reads no more: the read failed, the frame does not
// decode, or the link closed.
func (n *Node) readFrame(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Hello], l *inLink) (bool, error) {
	if err := stream.RecvMsg(&l.in); err != nil {
		return false, err
	}
	envs, types, err := l.in.envelopes()
	if err != nil {
		return false, status.Errorf(codes.Internal, "proc: a frame from %s does not decode: %v", l.peer.Name, err)
	}
	return l.deliver(n, envs, types), nil
}

// refuse turns away a link from an old incarnation of a node.
func (n *Node) refuse(peer NodeID, err error) error {
	n.log.Warn("refused a link from an old incarnation", "peer", peer, "err", err)
	return status.Error(codes.FailedPrecondition, err.Error())
}

func first(md metadata.MD, key string) string {
	if v := md.Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}
