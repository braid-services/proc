package proc_test

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// inMemory serves what register registers on an in-memory listener, with
// opts, and returns the dial options that reach it.
func inMemory(t *testing.T, register func(grpc.ServiceRegistrar), opts ...grpc.ServerOption) []grpc.DialOption {
	t.Helper()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(opts...)
	register(srv)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
	}
}

// newNode is node a, from cfg, stopped when the test ends.
func newNode(t *testing.T, cfg proc.Config) *proc.Node {
	t.Helper()
	n := unstopped(t, cfg)
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// unstopped is node a, from cfg.
func unstopped(t *testing.T, cfg proc.Config) *proc.Node {
	t.Helper()
	cfg.Name, cfg.Admit = "a", proc.AdmitAll
	if cfg.Resolver == nil {
		cfg.Resolver = proc.StaticResolver{}
	}
	n, err := proc.NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// wired is node a behind a server with opts, and a connection to that
// server, on which a test opens links as b would.
func wired(t *testing.T, cfg proc.Config, opts ...grpc.ServerOption) (*proc.Node, *grpc.ClientConn) {
	t.Helper()
	n := unstopped(t, cfg)
	dial := inMemory(t, n.Register, opts...)
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	cc, err := grpc.NewClient("passthrough:///a", dial...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return n, cc
}

// peerLink is a link to a opened by hand, as b would open it.
type peerLink struct {
	stream grpc.BidiStreamingClient[procv1.Frame, procv1.Frame]
	end    context.CancelFunc // ends it from b's side
}

// linkAs opens a link over cc as b's incarnation inc, which counts session
// ended sessions, and returns it with a's Hello.
func linkAs(t *testing.T, cc *grpc.ClientConn, inc, session uint64) (peerLink, *procv1.Hello) {
	t.Helper()
	l, hello, err := openLink(t, cc, inc, session)
	if err != nil {
		t.Fatalf("no Hello: %v", err)
	}
	return l, hello
}

// openLink is linkAs, which returns why a refused the link.
func openLink(t *testing.T, cc *grpc.ClientConn, inc, session uint64) (peerLink, *procv1.Hello, error) {
	ctx, cancel := context.WithCancel(t.Context())
	ctx = metadata.AppendToOutgoingContext(ctx, "braid-node", "b", "braid-incarnation", strconv.FormatUint(inc, 10),
		"braid-version", "1", "braid-session", strconv.FormatUint(session, 10))
	stream, err := procv1.NewNodeClient(cc).Link(ctx)
	if err == nil {
		var f *procv1.Frame
		if f, err = stream.Recv(); err == nil && len(f.GetEnvelopes()) == 1 {
			return peerLink{stream, cancel}, f.GetEnvelopes()[0].GetHello(), nil
		}
	}
	cancel()
	return peerLink{}, nil, cmp.Or(err, errors.New("not a Hello"))
}

// code waits for a to end the link and returns its status.
func (l peerLink) code() codes.Code {
	for {
		if _, err := l.stream.Recv(); err != nil {
			return status.Code(err)
		}
	}
}

// inbound is n's link from b.
func inbound(n *proc.Node) (proc.LinkInfo, bool) { return inboundFrom(n, "b") }

// inboundFrom is n's link from peer.
func inboundFrom(n *proc.Node, peer string) (proc.LinkInfo, bool) {
	for _, l := range n.Info().Links {
		if l.Peer.Name == peer && !l.Outbound {
			return l, true
		}
	}
	return proc.LinkInfo{}, false
}

// outbound is n's link to b, up.
func outbound(n *proc.Node) (proc.LinkInfo, bool) {
	for _, l := range n.Info().Links {
		if l.Peer.Name == "b" && l.Outbound && l.State == proc.LinkUp {
			return l, true
		}
	}
	return proc.LinkInfo{}, false
}

// peerServer is b's side of a's links, by hand: each Hello is hello, and the
// count of ended sessions each of a's dials carried goes to counts, if set.
// A link ends once a ends it, or drop is closed.
type peerServer struct {
	procv1.UnimplementedNodeServer
	hello  *procv1.Hello
	counts chan string
	drop   chan struct{}
}

func (p *peerServer) Link(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Frame]) error {
	if p.counts != nil {
		md, _ := metadata.FromIncomingContext(stream.Context())
		p.counts <- strings.Join(md.Get("braid-session"), ",")
	}
	if err := stream.Send(&procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_HELLO, Hello: p.hello}}}); err != nil {
		return err
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()
	select {
	case <-ended:
	case <-p.drop:
	}
	return nil
}

// toPeer is a Config whose dials to b reach p.
func toPeer(t *testing.T, p *peerServer) proc.Config {
	return proc.Config{
		Resolver:    proc.StaticResolver{"b": "passthrough:///b"},
		DialOptions: inMemory(t, func(s grpc.ServiceRegistrar) { procv1.RegisterNodeServer(s, p) }),
	}
}

// gate holds the first goroutine through it until it is opened.
type gate struct {
	once          sync.Once
	entered, gone chan struct{}
	open          func()
}

func newGate(t *testing.T) *gate {
	g := &gate{entered: make(chan struct{}), gone: make(chan struct{})}
	g.open = sync.OnceFunc(func() { close(g.gone) })
	t.Cleanup(g.open)
	return g
}

func (g *gate) pass() {
	if g != nil {
		g.once.Do(func() { close(g.entered); <-g.gone })
	}
}

// linkHooks counts a's link-ups with b and keeps why its sessions with b
// ended; up and down, if set, hold the first of each.
type linkHooks struct {
	proc.NopHooks
	up, down *gate
	ups      atomic.Int32
	mu       sync.Mutex
	downs    []error
}

func (h *linkHooks) OnLinkUp(peer proc.NodeID) {
	if peer.Name == "b" {
		h.ups.Add(1)
		h.up.pass()
	}
}

func (h *linkHooks) OnLinkDown(peer proc.NodeID, err error) {
	if peer.Name == "b" {
		h.mu.Lock()
		h.downs = append(h.downs, err)
		h.mu.Unlock()
		h.down.pass()
	}
}

func (h *linkHooks) ended() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.downs)
}

// hooksOnA installs h on node a only.
func hooksOnA(h proc.Hooks) proctest.Option {
	return proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == "a" {
			cfg.Hooks = h
		}
	})
}

// logRecords keeps the message of each record logged.
type logRecords struct {
	mu   sync.Mutex
	msgs []string
}

func (l *logRecords) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecords) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logRecords) WithGroup(string) slog.Handler            { return l }
func (l *logRecords) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs = append(l.msgs, r.Message)
	return nil
}

func (l *logRecords) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.msgs)
}

var unreachableB = proc.ResolverFunc(func(context.Context, string) (string, error) {
	return "", errors.New("unreachable")
})

var toB = proc.Named[*testpb.Ping]("b", "x")

// Each end counts each session that ended once: b drops its link from a, a
// sees its link to b end, and the next link says how many ended, the same
// on both sides.
func TestEachEndedSessionCountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		for range 2 {
			if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			b.Disconnect("a")
			synctest.Wait()
		}
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for _, n := range []*proc.Node{a, b} {
			if links := n.Info().Links; len(links) != 1 || links[0].Sessions != 2 {
				t.Fatalf("%s: %+v", n.Name(), links)
			}
		}
	})
}

// a's link to b ends with none from b: b is declared down, and b's next
// link goes in, and is announced, only once that end has been announced.
func TestTheNextSessionBeginsOnceTheLastOneEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOnA(h)}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		<-h.down.entered
		synctest.Wait()
		if err := b.SendTo(t.Context(), proc.Named[*testpb.Ping]("a", "x"), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := h.ups.Load(); n != 1 {
			t.Fatalf("b's next session began before its last one's end was announced: %d link-ups", n)
		}
		h.down.open()
		synctest.Wait()
		if n := h.ups.Load(); n != 2 {
			t.Fatalf("%d link-ups once the last session's end was announced", n)
		}
	})
}

// b's link goes while its start is still announced: two changes to b's
// links under way. The first to end leaves the other, and b's next link
// waits for both.
func TestTwoChangesToAPeersLinksSettleOneByOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{up: newGate(t), down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOnA(h)}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		toA := proc.Named[*testpb.Ping]("a", "x")
		if err := b.SendTo(t.Context(), toA, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		<-h.up.entered
		go a.Disconnect("b")
		synctest.Wait()
		h.up.open()
		<-h.down.entered
		synctest.Wait()
		if err := b.SendTo(t.Context(), toA, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := h.ups.Load(); n != 1 {
			t.Fatalf("b's next session began while its last one was being torn down: %d link-ups", n)
		}
		h.down.open()
		synctest.Wait()
		if n := h.ups.Load(); n != 2 {
			t.Fatalf("%d link-ups once the last session's end was announced", n)
		}
	})
}

// a's Hello counts the sessions with b's incarnation that ended, as a
// counts them: more than b does, if b missed an end, and none for an
// incarnation a has not met.
func TestHelloCountsTheSessionsOfThePeersIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cc := wired(t, proc.Config{})
		first, hello := linkAs(t, cc, 2, 0)
		if hello.GetSession() != 0 {
			t.Fatalf("the first Hello counts %d", hello.GetSession())
		}
		first.end()
		synctest.Wait()
		if _, hello := linkAs(t, cc, 2, 0); hello.GetSession() != 1 {
			t.Fatalf("a's Hello to b#2, which missed an end, counts %d", hello.GetSession())
		}
		if _, hello := linkAs(t, cc, 3, 0); hello.GetSession() != 0 {
			t.Fatalf("a's Hello to b#3, new to it, counts %d", hello.GetSession())
		}
	})
}

// A new incarnation of b ends the old one's session as a restart, whatever
// count of ended sessions it brings.
func TestARestartEndsTheOldSessionAsOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{}
		_, cc := wired(t, proc.Config{Hooks: h})
		linkAs(t, cc, 2, 0)
		linkAs(t, cc, 3, 5)
		synctest.Wait()
		if ended := h.ended(); len(ended) != 1 || ended[0] == nil || !strings.Contains(ended[0].Error(), "restarted as incarnation 3") {
			t.Fatalf("b#2's session ended with %v", ended)
		}
	})
}

// Stop does not wait on a dial that waits for a teardown of the peer's
// links: the dial gives up, as the node has stopped. The teardown's
// OnLinkDown runs on, and holds, the test's own Disconnect goroutine, which
// Stop does not wait for: its promise is that no hook runs on the node's
// goroutines once it returns.
func TestStopEndsADialWaitingOnATeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOnA(h)}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := b.SendTo(t.Context(), proc.Named[*testpb.Ping]("a", "x"), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		go a.Disconnect("b")
		<-h.down.entered
		synctest.Wait()
		sent := make(chan error, 1)
		go func() { sent <- a.SendTo(t.Context(), toB, &testpb.Ping{}) }()
		synctest.Wait()
		stop, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := a.Stop(stop); err != nil {
			t.Fatalf("Stop waited for the dial: %v", err)
		}
		if err := <-sent; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("the dial's send: %v", err)
		}
	})
}

// A link b gave up for its next one that comes in last, once that one has
// ended and a's link to b began the session after, ends nothing: a keeps its
// link to b, and b's next link goes in.
func TestALateLinkEndsNoLaterSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 2, Version: 1, Session: 1}}), hold)
		late, hello := linkAs(t, cc, 2, 1) // held once its Hello is sent
		if hello.GetSession() != 1 {
			t.Fatalf("the late link's Hello counts %d", hello.GetSession())
		}
		next, _ := linkAs(t, cc, 2, 0)
		next.end()
		synctest.Wait()
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		release()
		if code := late.code(); code != codes.Aborted {
			t.Fatalf("the late link ended with %v", code)
		}
		synctest.Wait()
		if _, ok := outbound(a); !ok {
			t.Fatalf("refusing the late link took a's link to b: %+v", a.Info().Links)
		}
		linkAs(t, cc, 2, 1)
		synctest.Wait()
		if _, ok := inbound(a); !ok {
			t.Fatalf("b's next link did not go in: %+v", a.Info().Links)
		}
	})
}

// A link from a newer incarnation than the last link in, though that one
// came after it, goes in as the restart it is.
func TestALateLinkOfANewerIncarnationGoesIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, proc.Config{}, hold)
		linkAs(t, cc, 3, 0)
		linkAs(t, cc, 2, 0)
		release()
		synctest.Wait()
		if l, ok := inbound(a); !ok || l.Peer.Incarnation != 3 {
			t.Fatalf("a's link from b: %+v", a.Info().Links)
		}
	})
}

// A late link from an incarnation replaced meanwhile is told it is old.
func TestALateLinkOfAReplacedIncarnationIsOld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 3, Version: 1}}), hold)
		late, _ := linkAs(t, cc, 2, 0)
		linkAs(t, cc, 2, 0)
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil { // a reaches b#3
			t.Fatal(err)
		}
		release()
		if code := late.code(); code != codes.FailedPrecondition {
			t.Fatalf("the late link ended with %v", code)
		}
	})
}

// A count of ended sessions above MaxUint64/2, which no node reaches, is
// refused at the handshake either way, as malformed: counted on from, it
// would wrap.
//
// Guards I08.
func TestASessionCountNoNodeReachesIsRefused(t *testing.T) {
	const tooMany = math.MaxUint64/2 + 1
	t.Run("by a's server", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			if _, _, err := openLink(t, cc, 2, tooMany); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("a link counting %d ended sessions: %v", uint64(tooMany), err)
			}
			if links := a.Info().Links; len(links) != 0 {
				t.Fatalf("links %+v", links)
			}
		})
	})
	t.Run("by a's dial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := newNode(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1, Session: tooMany}}))
			if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "handshake") {
				t.Fatalf("a dial answered counting %d ended sessions: %v", uint64(tooMany), err)
			}
			if _, ok := outbound(a); ok {
				t.Fatalf("links %+v", a.Info().Links)
			}
		})
	})
}

// Counts of ended sessions travel in decimal, up to the largest a node
// takes, and incarnations up to the largest uint64.
func TestCountsTravelInDecimal(t *testing.T) {
	t.Run("to a", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			for _, session := range []uint64{10, math.MaxUint64 / 2} {
				if _, hello := linkAs(t, cc, 2, session); hello.GetSession() != session {
					t.Fatalf("b counts %d ended sessions, a's Hello %d", session, hello.GetSession())
				}
			}
			linkAs(t, cc, math.MaxUint64, 0)
			synctest.Wait()
			if l, ok := inbound(a); !ok || l.Peer.Incarnation != math.MaxUint64 {
				t.Fatalf("a's link from b: %+v", a.Info().Links)
			}
		})
	})
	t.Run("from a", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1, Session: 12}, counts: make(chan string, 4), drop: make(chan struct{})}
			cfg := toPeer(t, b)
			cfg.DialBackoff = -1
			a := newNode(t, cfg)
			if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			<-b.counts
			close(b.drop) // the 13th session ends
			synctest.Wait()
			_ = a.SendTo(t.Context(), toB, &testpb.Ping{})
			if count := <-b.counts; count != "13" {
				t.Fatalf("a's dial counts %q ended sessions", count)
			}
		})
	})
}

// A link counts the envelopes it carries, and the bytes of their message
// bodies, each way.
func TestLinksCountWhatTheyCarry(t *testing.T) {
	t.Run("a message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b")
			a, b := c.Node("a"), c.Node("b")
			to, got := collector(t, b)
			m := wrapperspb.Bytes(make([]byte, 100))
			if err := to.Send(t.Context(), a, m); err != nil {
				t.Fatal(err)
			}
			recv(t, got)
			synctest.Wait()
			out, _ := outbound(a)
			in, _ := inboundFrom(b, "a")
			for _, l := range []proc.LinkInfo{out, in} {
				if l.Messages != 1 || l.Bytes != uint64(proto.Size(m)) {
					t.Fatalf("%+v, want a message of %d bytes", l, proto.Size(m))
				}
			}
		})
	})
	t.Run("a frame of two", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			to, got := collector(t, a)
			l, _ := linkAs(t, cc, 2, 0)
			var bytes int
			var envs []*procv1.Envelope
			for _, m := range []proto.Message{&testpb.Ping{N: 1}, wrapperspb.Bytes(make([]byte, 300))} {
				body, err := proto.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				bytes += len(body)
				envs = append(envs, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, ToIncarnation: to.PID().Incarnation, ToId: to.PID().ID,
					BodyType: string(proto.MessageName(m)), Body: body})
			}
			if err := l.stream.Send(&procv1.Frame{Envelopes: envs}); err != nil {
				t.Fatal(err)
			}
			recv(t, got)
			recv(t, got)
			synctest.Wait()
			if in, _ := inbound(a); in.Messages != 2 || in.Bytes != uint64(bytes) {
				t.Fatalf("%+v, want 2 messages of %d bytes", in, bytes)
			}
		})
	})
}

// ctx bounds only the wait for a dial: a send over a live link goes whatever
// its ctx, one with a ctx already done starts no dial, and a stopped node
// says so.
func TestASendsContextBoundsOnlyItsDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var resolves atomic.Int32
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				r := cfg.Resolver
				cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, node string) (string, error) {
					resolves.Add(1)
					return r.Resolve(ctx, node)
				})
			}
		})}, "a", "b", "c")
		a := c.Node("a")
		to, got := collector(t, c.Node("b"))
		if err := to.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		done, cancel := context.WithCancel(t.Context())
		cancel()
		if err := to.Send(done, a, &testpb.Ping{}); err != nil {
			t.Fatalf("a send over a live link, its ctx done: %v", err)
		}
		recv(t, got)
		dials := resolves.Load()
		if err := proc.Named[*testpb.Ping]("c", "x").Send(done, a, &testpb.Ping{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("a send to c, its ctx done: %v", err)
		}
		synctest.Wait()
		if resolves.Load() != dials || slices.Contains(a.Peers(), "c") {
			t.Fatal("a send whose ctx was done dialed")
		}
		if err := a.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := to.Send(done, a, &testpb.Ping{}); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("a send from a stopped node, its ctx done: %v", err)
		}
	})
}

// A message to no node fails, and dials nothing.
func TestAnEmptyDestinationIsNotDialed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var resolves atomic.Int32
		a := newNode(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			resolves.Add(1)
			return "", errors.New("unreachable")
		})})
		if err := a.SendTo(t.Context(), proc.PID{}, &testpb.Ping{}); err == nil || errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("got %v", err)
		}
		synctest.Wait()
		if resolves.Load() != 0 || len(a.Info().Links) != 0 {
			t.Fatalf("%d dials, links %+v", resolves.Load(), a.Info().Links)
		}
	})
}

// Each failed dial doubles the wait, from a 32nd of DialBackoff up to it,
// each less up to a fifth; a backoff left alone for DialBackoff is kept, and
// forgotten once left longer.
func TestDialBackoffDoublesUpToItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 40 * time.Nanosecond
		a := newNode(t, proc.Config{DialBackoff: limit, Resolver: unreachableB})
		for _, wait := range []time.Duration{1, 2, 4, 8, 16, 32, 40, 40} {
			if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
				t.Fatalf("the send after the wait must dial, and fail: %v", err)
			}
			retry := downLink(t, a).RetryAt
			if got := time.Until(retry); got > wait || 5*got <= 4*wait {
				t.Fatalf("a waits %v, want %v less up to a fifth", got, wait)
			}
			time.Sleep(time.Until(retry))
		}
		time.Sleep(limit)
		downLink(t, a)
		time.Sleep(time.Nanosecond)
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("a backoff left alone for longer than DialBackoff: %+v", links)
		}
	})
}

// The first wait is jittered down by up to a fifth.
func TestDialBackoffJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newNode(t, proc.Config{DialBackoff: 32 * time.Second, Resolver: unreachableB}) // waits a second
		var most time.Duration
		for range 200 {
			_ = a.SendTo(t.Context(), toB, &testpb.Ping{})
			jitter := time.Second - time.Until(downLink(t, a).RetryAt)
			if jitter < 0 || jitter >= time.Second/5 {
				t.Fatalf("jittered by %v", jitter)
			}
			most = max(most, jitter)
			a.Disconnect("b") // forgets the backoff
		}
		// Uniform jitter stays under a sixth in 200 waits with odds of (5/6)^200,
		// under 1e-15.
		if most <= time.Second/6 {
			t.Fatalf("the most jitter in 200 waits is %v", most)
		}
	})
}

// A link that ends DialTimeout after it came up, not within it, is not
// young: the next send dials at once.
func TestALinkThatLastedDialTimeoutIsNotYoung(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(time.Hour, func(_ string, cfg *proc.Config) { cfg.DialTimeout = time.Second }), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		l, _ := outbound(a)
		time.Sleep(time.Until(l.EstablishedAt.Add(time.Second)))
		b.Disconnect("a")
		synctest.Wait()
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatalf("after a link that lasted DialTimeout: %v", err)
		}
	})
}

// A link that ends young doubles the wait its dial came after, and says why.
func TestAYoungLinkDoublesTheWaitBeforeIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(32*time.Second), "a", "b") // the first wait is a second
		a, b := c.Node("a"), c.Node("b")
		c.Partition("a", "b")
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatal(err)
		}
		time.Sleep(time.Until(downLink(t, a).RetryAt))
		c.Heal("a", "b")
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		synctest.Wait()
		l := downLink(t, a)
		if wait := time.Until(l.RetryAt); wait > 2*time.Second || 5*wait <= 8*time.Second {
			t.Fatalf("after a wait of a second, a waits %v", wait)
		}
		if !strings.Contains(l.LastError, "its link ended") {
			t.Fatalf("LastError %q", l.LastError)
		}
	})
}

// With DialBackoff negative, a link that ends young backs nothing off, and
// the log does not say it does.
func TestNoBackoffIsLoggedWithoutOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(logs)), proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.DialBackoff = -1
		})}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		synctest.Wait()
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		for _, m := range logs.messages() {
			if strings.Contains(m, "backing off") {
				t.Fatalf("logged %q", m)
			}
		}
	})
}

// A dial that fails once its node has stopped leaves no backoff behind.
func TestAStoppedNodeListsNoLinks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		a := newNode(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			<-release
			return "", errors.New("unreachable")
		})})
		go func() { _ = a.SendTo(t.Context(), toB, &testpb.Ping{}) }()
		synctest.Wait()
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(context.Background()) }()
		synctest.Wait()
		close(release)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("links %+v", links)
		}
	})
}

// A Resolver that runs out the dial's time says so.
func TestNoAddressWithinDialTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := newNode(t, proc.Config{DialTimeout: time.Second, Resolver: proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})})
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "no address within DialTimeout (1s)") {
			t.Fatalf("got %v", err)
		}
	})
}

// A Hello is an envelope of kind Hello, whatever else carries one.
func TestAHelloIsOfItsKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frame := &procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_EXIT, Hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1}}}}
		a := nodeAgainst(t, &fakePeer{hello: frame}, time.Second)
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "expected Hello") {
			t.Fatalf("got %v", err)
		}
	})
}

// A session the peer ends cleanly ends with no error: b drops a's link to
// it, or b stops, and half-closes its link to a.
func TestASessionEndedCleanlyEndsWithNoError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to string
		end      func(c *proctest.Cluster)
	}{
		{"dropped", "a", "b", func(c *proctest.Cluster) { c.Node("b").Disconnect("a") }},
		{"stopped", "b", "a", func(c *proctest.Cluster) { c.Stop("b") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &linkHooks{}
				c := proctest.NewWith(t, []proctest.Option{hooksOnA(h)}, "a", "b")
				if err := c.Node(tc.from).SendTo(t.Context(), proc.Named[*testpb.Ping](tc.to, "x"), &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
				tc.end(c)
				synctest.Wait()
				if ended := h.ended(); len(ended) != 1 || ended[0] != nil {
					t.Fatalf("the session ended with %v", ended)
				}
			})
		})
	}
}

// A node that cuts its peer's link, having no way to answer back, declares
// the peer down, as for any link that ended.
func TestACutLinkEndsTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(unreachable(nil)), hooksOnA(h)}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := b.CallTo[*testpb.Ping](t.Context(), proc.Named[*testpb.Ping]("a", "nobody"), &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("call: %v", err)
		}
		synctest.Wait()
		if slices.Contains(a.Peers(), "b") || len(h.ended()) != 1 {
			t.Fatalf("a's peers %v, sessions with b ended %v", a.Peers(), h.ended())
		}
	})
}

// MaxMessageSize is at least 64 KiB.
func TestMaxMessageSizeIsAtLeast64KiB(t *testing.T) {
	for size, ok := range map[int]bool{64<<10 - 1: false, 64 << 10: true} {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, MaxMessageSize: size})
		if (err == nil) != ok {
			t.Fatalf("MaxMessageSize %d: %v", size, err)
		}
		if n != nil {
			_ = n.Stop(context.Background())
		}
	}
}
