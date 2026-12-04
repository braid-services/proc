package proc_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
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

// fakePeer is a braid.proc.v1.Node server that misbehaves in a chosen way.
type fakePeer struct {
	procv1.UnimplementedNodeServer
	hello *procv1.Frame
	err   error
	hang  bool
	held  chan struct{} // if set, the Hello waits until it is closed
	drop  chan struct{} // if set, the stream ends once it is closed
}

func (f *fakePeer) Link(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Frame]) error {
	if f.err != nil {
		return f.err
	}
	if f.hang {
		<-stream.Context().Done()
		return nil
	}
	if f.held != nil {
		<-f.held
	}
	if err := stream.Send(f.hello); err != nil {
		return err
	}
	if f.drop != nil {
		<-f.drop
		return nil
	}
	for {
		if _, err := stream.Recv(); err != nil {
			return nil
		}
	}
}

func nodeAgainst(t *testing.T, peer *fakePeer, dialTimeout time.Duration) *proc.Node {
	t.Helper()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	procv1.RegisterNodeServer(srv, peer)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	n, err := proc.NewNode(proc.Config{
		Admit:    proc.AdmitAll,
		Name:     "a",
		Resolver: proc.StaticResolver{"b": "passthrough:///b"},
		DialOptions: func(string) []grpc.DialOption {
			return []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
			}
		},
		DialTimeout: dialTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

func TestHandshakeFailures(t *testing.T) {
	frame := func(envs ...*procv1.Envelope) *procv1.Frame { return &procv1.Frame{Envelopes: envs} }
	hello := func(node string, version uint32) *procv1.Frame {
		return frame(&procv1.Envelope{Kind: procv1.Kind_KIND_HELLO, Hello: &procv1.Hello{Node: node, Incarnation: 1, Version: version}})
	}
	cases := []struct {
		name string
		peer *fakePeer
		want string
	}{
		{"server error", &fakePeer{err: status.Error(codes.PermissionDenied, "no")}, "PermissionDenied"},
		{"not a hello", &fakePeer{hello: frame(&procv1.Envelope{Kind: procv1.Kind_KIND_EXIT})}, "expected Hello"},
		{"empty frame", &fakePeer{hello: frame()}, "expected Hello"},
		{"wrong version", &fakePeer{hello: hello("b", 99)}, "protocol 99"},
		{"wrong node", &fakePeer{hello: hello("c", 1)}, `reached "c"`},
		{"no hello", &fakePeer{hang: true}, "no Hello within DialTimeout (200ms): context canceled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := nodeAgainst(t, tc.peer, 200*time.Millisecond)
				err := n.SendTo(t.Context(), proc.Named[*testpb.Ping]("b", "x"), &testpb.Ping{})
				if !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("got %v", err)
				}
			})
		})
	}
}

// A Disconnect that comes while the node dials the peer drops the link the
// dial makes, as it drops the links there are: what waits for the dial fails,
// unsent, and nothing goes over a link the peer may have ended already.
func TestDisconnectDropsADialUnderWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := make(chan struct{})
		hello := &procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_HELLO, Hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1}}}}
		n := nodeAgainst(t, &fakePeer{hello: hello, held: held}, time.Minute)
		sent := make(chan error, 1)
		go func() { sent <- n.SendTo(t.Context(), proc.Named[*testpb.Ping]("b", "x"), &testpb.Ping{}) }()
		synctest.Wait() // the dial waits for b's Hello
		if n.Disconnect("b") {
			t.Fatal("Disconnect found a link to drop")
		}
		close(held)
		err := <-sent
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || !le.Unsent || !strings.Contains(err.Error(), "disconnected") {
			t.Fatalf("got %v", err)
		}
		if peers := peersOf(n); len(peers) != 0 {
			t.Fatalf("the dial's link went in: %v", peers)
		}
	})
}

// sessionHello is b's Hello, counting ended sessions as given.
func sessionHello(session uint64) *procv1.Frame {
	return &procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_HELLO, Hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1, Session: session}}}}
}

// A Hello that counts more ended sessions than the node does tells it the
// peer ended one it did not see end: the node takes the count, and LinkInfo
// shows it.
// Guards I08.
func TestHelloCountsMoreEndedSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := nodeAgainst(t, &fakePeer{hello: sessionHello(5)}, time.Second)
		if err := n.SendTo(t.Context(), proc.Named[*testpb.Ping]("b", "x"), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if links := n.Info().Links; len(links) != 1 || links[0].Sessions != 5 {
			t.Fatalf("links %+v", links)
		}
	})
}

// A Hello that counts fewer ended sessions than the node does answers a dial
// made before the node ended its session with the peer: its link is dropped,
// and the failure is not the peer's, so it does not back off.
// Guards I08.
func TestHelloFromASessionThatEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		drop := make(chan struct{})
		n := nodeAgainst(t, &fakePeer{hello: sessionHello(0), drop: drop}, time.Second)
		to := proc.Named[*testpb.Ping]("b", "x")
		if err := n.SendTo(t.Context(), to, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		close(drop) // b ends the link, and the node its session with b
		time.Sleep(time.Minute)
		for range 2 {
			err := n.SendTo(t.Context(), to, &testpb.Ping{})
			if le, ok := errors.AsType[*proc.LinkError](err); !ok || !le.Unsent || backedOff(err) || !strings.Contains(err.Error(), "the session it was dialed in ended") {
				t.Fatalf("got %v", err)
			}
		}
	})
}

// A dial that gets no answer ends at DialTimeout, for a node's send and a
// process's alike: not at gRPC's 20s connect timeout, and not never.
func TestDialTimeoutBoundsTheDial(t *testing.T) {
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tcp.Close() })
	unserved := bufconn.Listen(1 << 20)
	t.Cleanup(func() { _ = unserved.Close() })
	cases := []struct {
		name string
		dial func(ctx context.Context, _ string) (net.Conn, error)
		opts []grpc.DialOption
		want string
	}{{
		// The connect never completes: nothing accepts it.
		name: "no connect",
		dial: func(ctx context.Context, _ string) (net.Conn, error) { return unserved.DialContext(ctx) },
		want: "no connection within DialTimeout (100ms): context canceled",
	}, {
		// The kernel accepts the connection, and nothing ever speaks on it:
		// a frozen process.
		name: "silent peer",
		dial: func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", tcp.Addr().String())
		},
		want: "no connection within DialTimeout (100ms)",
	}, {
		// WaitForReady waits through failed connects; the message keeps why
		// they failed.
		name: "wait for ready",
		dial: func(context.Context, string) (net.Conn, error) {
			return nil, errors.New("certificate signed by unknown authority")
		},
		opts: []grpc.DialOption{grpc.WithDefaultCallOptions(grpc.WaitForReady(true))},
		want: "no connection within DialTimeout (100ms): latest balancer error",
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n, err := proc.NewNode(proc.Config{
				Admit:    proc.AdmitAll,
				Name:     "a",
				Resolver: proc.StaticResolver{"b": "passthrough:///b"},
				DialOptions: func(string) []grpc.DialOption {
					return append([]grpc.DialOption{
						grpc.WithTransportCredentials(insecure.NewCredentials()),
						grpc.WithContextDialer(tc.dial),
					}, tc.opts...)
				},
				DialTimeout: 100 * time.Millisecond,
				DialBackoff: -1, // the process's send dials too
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = n.Stop(context.Background()) })
			to := proc.Named[*testpb.Ping]("b", "x")
			check := func(who string, start time.Time, err error) {
				t.Helper()
				if !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("%s: got %v", who, err)
				}
				if tc.opts != nil && !strings.Contains(err.Error(), "certificate signed by unknown authority") {
					t.Fatalf("%s: the cause is lost: %v", who, err)
				}
				if d := time.Since(start); d > 5*time.Second {
					t.Fatalf("%s: the dial took %v", who, d)
				}
			}

			start := time.Now()
			check("node", start, n.SendTo(t.Context(), to, &testpb.Ping{}))

			type result struct {
				start time.Time
				err   error
			}
			sent := make(chan result, 1)
			if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
				start := time.Now()
				sent <- result{start, p.SendTo(to, &testpb.Ping{})}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			select {
			case r := <-sent:
				check("process", r.start, r.err)
			case <-time.After(10 * time.Second):
				t.Fatal("process: the dial did not end")
			}
		})
	}
}

func TestContextBoundsTheDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Node a resolves its peers only once released, so its first dial hangs.
		release := make(chan struct{})
		var resolves atomic.Int32
		var c *proctest.Cluster
		c = proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Resolver = proc.ResolverFunc(func(ctx context.Context, node string) (string, error) {
					resolves.Add(1)
					select {
					case <-release:
					case <-ctx.Done():
						return "", ctx.Err()
					}
					return c.Resolver().Resolve(ctx, node)
				})
			}
		})}, "a", "b")
		a := c.Node("a")
		sink, got := collector(t, c.Node("b"))
		ping := func(ctx context.Context, n int64) error { return sink.Send(ctx, a, &testpb.Ping{N: n}) }

		// A sender whose ctx is already done does not start a dial.
		done, cancel := context.WithCancel(t.Context())
		cancel()
		if err := ping(done, 0); !errors.Is(err, context.Canceled) || resolves.Load() != 0 {
			t.Fatalf("got %v after %d resolves", err, resolves.Load())
		}
		if err := a.Exit(done, sink, "killed"); !errors.Is(err, context.Canceled) || resolves.Load() != 0 {
			t.Fatalf("exit: got %v after %d resolves", err, resolves.Load())
		}
		// One whose ctx ends stops waiting for the dial, and its message is not sent...
		short, cancelShort := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancelShort()
		if err := ping(short, 1); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		// ...while the same dial goes on for those still waiting.
		sent := make(chan error, 1)
		go func() { sent <- ping(t.Context(), 2) }()
		close(release)
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
		if err := ping(t.Context(), 3); err != nil {
			t.Fatal(err)
		}
		for _, want := range []int64{2, 3} {
			if m := recv(t, got); m.Body.(*testpb.Ping).GetN() != want {
				t.Fatalf("got %+v, want %d", m, want)
			}
		}
		if n := resolves.Load(); n != 1 {
			t.Fatalf("%d dials, want one shared", n)
		}
	})
}

func TestInboundRejections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		// Reach a's server directly with hand-made metadata.
		ln := bufconn.Listen(1 << 20)
		srv := grpc.NewServer()
		c.Node("a").Register(srv)
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(srv.Stop)
		cc, err := grpc.NewClient("passthrough:///a",
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		client := procv1.NewNodeClient(cc)
		open := func(md ...string) error {
			c, cancel := context.WithTimeout(t.Context(), time.Second)
			if len(md) > 0 {
				c = metadata.AppendToOutgoingContext(c, md...)
			}
			stream, err := client.Link(c)
			if err != nil {
				cancel()
				return err
			}
			_, err = stream.Recv()
			if err != nil {
				cancel()
				return err
			}
			t.Cleanup(cancel) // keep the stream open for the rest of the test
			return nil
		}
		if err := open(); status.Code(err) != codes.FailedPrecondition { // no version at all
			t.Fatalf("no metadata: %v", err)
		}
		// A node speaking another protocol version is refused, saying which.
		if err := open("braid-version", "9", "braid-node", "other"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "protocol version 9") {
			t.Fatalf("protocol 9: %v", err)
		}
		if err := open("braid-version", "1"); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("no name: %v", err)
		}
		if err := open("braid-version", "1", "braid-node", "a"); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("own name: %v", err)
		}
		if err := open("braid-version", "1", "braid-node", "z", "braid-incarnation", "5"); err != nil {
			t.Fatalf("good hello: %v", err)
		}
		// A second link from the same peer replaces the first, which is still open.
		if err := open("braid-version", "1", "braid-node", "z", "braid-incarnation", "6"); err != nil {
			t.Fatalf("replacement: %v", err)
		}
		eventually(t, "the replacement link", func() bool {
			links := c.Node("a").Info().Links
			return len(links) == 1 && links[0].Peer.Incarnation == 6
		})
	})
}

// Guards I17.
func TestAdmitRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := bufconn.Listen(1 << 20)
		srv := grpc.NewServer()
		n, err := proc.NewNode(proc.Config{
			Name:     "b",
			Resolver: proc.StaticResolver{},
			Admit: func(_ context.Context, peer proc.NodeID) (proc.Policy, error) {
				if peer.Name != "trusted" {
					return nil, errors.New("unknown peer " + peer.Name)
				}
				return nil, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		n.Register(srv)
		go func() { _ = srv.Serve(ln) }()
		t.Cleanup(srv.Stop)
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		for _, name := range []string{"a", "trusted"} {
			a, err := proc.NewNode(proc.Config{
				Admit:    proc.AdmitAll,
				Name:     name,
				Resolver: proc.StaticResolver{"b": "passthrough:///b"},
				DialOptions: func(string) []grpc.DialOption {
					return []grpc.DialOption{
						grpc.WithTransportCredentials(insecure.NewCredentials()),
						grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
					}
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			err = a.SendTo(t.Context(), proc.Named[*testpb.Ping]("b", "x"), &testpb.Ping{})
			if name == "a" && (err == nil || !strings.Contains(err.Error(), "unknown peer a")) {
				t.Fatalf("a: %v", err)
			}
			if name == "trusted" && err != nil {
				t.Fatalf("trusted: %v", err)
			}
			_ = a.Stop(context.Background())
		}
	})
}

// A call's LinkError is Unsent when the message never left the node: the
// peer could not be reached. When the link broke under a call waiting for
// its reply, the peer may have handled it, and the error says nothing more.
func TestLinkErrorUnsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		called := make(chan struct{})
		if _, err := c.Node("b").Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			close(called)
			_, err := p.Receive() // never answers
			return err
		}, proc.WithName("silent")); err != nil {
			t.Fatal(err)
		}
		silent := proc.Named[*testpb.Ping]("b", "silent")

		failed := make(chan error, 1)
		go func() {
			_, err := silent.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{})
			failed <- err
		}()
		<-called
		c.Partition("a", "b")
		le, ok := errors.AsType[*proc.LinkError](<-failed)
		if !ok || le.Unsent || !errors.Is(le, proc.ErrNoConnection) {
			t.Fatalf("a call the link broke under: %v", le)
		}

		_, err := silent.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{})
		le, ok = errors.AsType[*proc.LinkError](err)
		if !ok || !le.Unsent || !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("a call that never left: %v", err)
		}
	})
}

// stall makes a server's streams stop reading until resume is closed, as a
// peer that cannot keep up does: what is sent to it waits in gRPC's flow
// control, and then on the sender's link.
func stall(resume <-chan struct{}) grpc.ServerOption {
	return grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, stalledStream{ss, resume})
	})
}

type stalledStream struct {
	grpc.ServerStream
	resume <-chan struct{}
}

func (s stalledStream) RecvMsg(m any) error {
	select {
	case <-s.resume:
	case <-s.Context().Done():
	}
	return s.ServerStream.RecvMsg(m)
}

// mesh starts a node configured by cfg for each name, each behind an
// in-memory listener whose server takes opts[name], all able to reach one
// another. The options cfg.DialOptions gives come after the mesh's own.
func mesh(t *testing.T, cfg proc.Config, opts map[string][]grpc.ServerOption, names ...string) map[string]*proc.Node {
	t.Helper()
	lns := map[string]*bufconn.Listener{}
	for _, name := range names {
		lns[name] = bufconn.Listen(1 << 20)
	}
	nodes := map[string]*proc.Node{}
	more := cfg.DialOptions
	cfg.Resolver = proc.ResolverFunc(func(_ context.Context, node string) (string, error) { return "passthrough:///" + node, nil })
	cfg.DialOptions = func(peer string) []grpc.DialOption {
		opts := []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) { return lns[addr].DialContext(ctx) }),
		}
		if more != nil {
			opts = append(opts, more(peer)...)
		}
		return opts
	}
	for _, name := range names {
		cfg.Name = name
		n, err := proc.NewNode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer(opts[name]...)
		n.Register(srv)
		go func() { _ = srv.Serve(lns[name]) }()
		t.Cleanup(func() {
			stop, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = n.Stop(stop)
			srv.Stop()
		})
		if err := n.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		nodes[name] = n
	}
	return nodes
}

// A peer that cannot keep up fills the link to it, and then what is sent to
// it fails at once, as unsent, while other peers are sent to as before. Once
// it catches up, everything its link took arrives, in order, and nothing it
// refused.
func TestSlowPeerFillsItsOwnLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		resume := make(chan struct{})
		nodes := mesh(t, proc.Config{Admit: proc.AdmitAll, MaxQueuedBytes: 1 << 20}, map[string][]grpc.ServerOption{"b": {stall(resume)}}, "a", "b", "c")
		a := nodes["a"]
		slow, got := collector(t, nodes["b"])
		fast := spawnEcho(t, nodes["c"])
		send := func(i int) error {
			body := make([]byte, 256<<10) // 4 of them fill the link
			binary.BigEndian.PutUint64(body, uint64(i))
			return slow.Send(ctx(t), a, &wrapperspb.BytesValue{Value: body})
		}

		// Flow control takes the first few; the link is full once the writer
		// waits on it, not merely because it has yet to run.
		sent := 0
		var err error
		for sent < 200 {
			if err = send(sent); err != nil {
				synctest.Wait()
				if err = send(sent); err != nil {
					break
				}
			}
			sent++
		}
		le, ok := errors.AsType[*proc.LinkError](err)
		if !ok || !le.Unsent || !errors.Is(err, proc.ErrLinkBusy) {
			t.Fatalf("after %d sends: %v", sent, err)
		}
		if _, err := slow.Call[proto.Message](ctx(t), a, &testpb.Ping{}); !errors.Is(err, proc.ErrLinkBusy) {
			t.Fatalf("a call to the slow peer: %v", err)
		}
		link := func() proc.LinkInfo {
			t.Helper()
			for _, l := range a.Info().Links {
				if l.Peer.Name == "b" && l.Outbound {
					return l
				}
			}
			t.Fatal("no link to b")
			panic("unreachable")
		}
		size := proto.Size(&wrapperspb.BytesValue{Value: make([]byte, 256<<10)})
		if l := link(); l.Queued != 4 || l.QueuedBytes != 4*size {
			t.Fatalf("queued %d, %d bytes", l.Queued, l.QueuedBytes)
		}
		if r, err := fast.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("a call to another peer: %v %v", r, err)
		}

		close(resume)
		for i := range sent {
			m := recv(t, got)
			if v := m.Body.(*wrapperspb.BytesValue).GetValue(); binary.BigEndian.Uint64(v) != uint64(i) {
				t.Fatalf("got %d, want %d", binary.BigEndian.Uint64(v), i)
			}
		}
		synctest.Wait()
		if l := link(); l.Queued != 0 || l.QueuedBytes != 0 {
			t.Fatalf("queued %d, %d bytes once caught up", l.Queued, l.QueuedBytes)
		}
		if err := send(sent); err != nil {
			t.Fatal(err)
		}
		if v := recv(t, got).Body.(*wrapperspb.BytesValue).GetValue(); binary.BigEndian.Uint64(v) != uint64(sent) {
			t.Fatalf("got %d after catching up", binary.BigEndian.Uint64(v))
		}
	})
}

// A link the peer ended before it went in, whose Hello it had, stays out
// once the peer's next link went in: what it carries was sent before
// everything the next one carried, which is already delivered, and the
// session the next one began goes on.
// Guards I06.
func TestLinkAfterTheNextOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		nodes := mesh(t, proc.Config{Admit: proc.AdmitAll}, map[string][]grpc.ServerOption{"b": {hold}}, "a", "b")
		t.Cleanup(release)
		a := nodes["a"]
		to, got := collector(t, nodes["b"])
		ping := func(n int64) {
			t.Helper()
			if err := a.SendTo(t.Context(), to, &testpb.Ping{N: n}); err != nil {
				t.Fatal(err)
			}
		}
		ping(1) // b holds the link after its Hello, and 1 with it
		a.Disconnect("b")
		ping(2)
		if m := <-got; m.Body.(*testpb.Ping).GetN() != 2 {
			t.Fatalf("got %v, want 2", m.Body)
		}
		w, downs := watcher(t, nodes["b"])
		w.Monitor(spawnEcho(t, a))
		synctest.Wait()
		release()
		synctest.Wait()
		select {
		case m := <-got:
			t.Fatalf("got %v after 2", m.Body)
		case m := <-downs:
			t.Fatalf("the session ended: %+v", m.Down)
		default:
		}
	})
}

// A link the peer gave up, though not their session, that comes after its
// next one ends the session, as a link that broke would: what the peer
// wrote on it is not read, and a call it carried fails rather than wait for
// an answer that never comes.
func TestLinkAfterTheNextOneOfItsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		cuts := make(chan context.CancelFunc, 2)
		cfg := proc.Config{Admit: proc.AdmitAll, DialBackoff: -1, DialOptions: func(peer string) []grpc.DialOption {
			if peer != "b" {
				return nil
			}
			return []grpc.DialOption{grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				ctx, cancel := context.WithCancel(ctx)
				select {
				case cuts <- cancel:
				default:
				}
				return streamer(ctx, desc, cc, method, opts...)
			})}
		}}
		nodes := mesh(t, cfg, map[string][]grpc.ServerOption{"b": {hold}}, "a", "b")
		t.Cleanup(release)
		a, b := nodes["a"], nodes["b"]
		// b's link to a first, so that a keeps the session when its link to b
		// breaks.
		toA, _ := collector(t, a)
		if err := b.SendTo(t.Context(), toA, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		echo, asked := answering(t, b)
		called := make(chan error, 1)
		go func() {
			_, err := a.CallTo[*testpb.Pong](t.Context(), echo, &testpb.Ping{N: 1})
			called <- err
		}()
		synctest.Wait() // the call is on the link b holds
		(<-cuts)()
		synctest.Wait()
		toB, got := collector(t, b)
		if err := a.SendTo(t.Context(), toB, &testpb.Ping{N: 2}); err != nil {
			t.Fatal(err)
		}
		<-got
		release()
		synctest.Wait()
		select {
		case err := <-called:
			if !errors.Is(err, proc.ErrNoConnection) {
				t.Fatalf("the call on the link b did not read: %v", err)
			}
		default:
			t.Fatal("the call on the link b did not read still waits")
		}
		if len(asked) != 0 {
			t.Fatalf("the call was read: %v", (<-asked).Body)
		}
	})
}

// holdFirstLink is a server option under whose first link the handler, once
// its Hello is sent, waits until release is called.
func holdFirstLink() (hold grpc.ServerOption, release func()) {
	released := make(chan struct{})
	var held atomic.Bool
	hold = grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if held.CompareAndSwap(false, true) {
			ss = heldStream{ss, released}
		}
		return handler(srv, ss)
	})
	return hold, sync.OnceFunc(func() { close(released) })
}

// heldStream is a server stream whose sends return once release is closed.
type heldStream struct {
	grpc.ServerStream
	release <-chan struct{}
}

func (s heldStream) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	<-s.release
	return err
}

func TestPartitionAndHeal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		w, ch := watcher(t, a)
		e, _ := b.Spawn(echo, proc.WithName("echo"))
		w.Monitor(e)
		if _, err := e.Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		c.Partition("a", "b")
		if m := recv(t, ch); m.Down == nil || m.Down.Reason != proc.ReasonNoConnection {
			t.Fatalf("got %+v", m.Down)
		}
		if _, err := a.CallTo[*testpb.Pong](ctx(t), e, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("partitioned call: %v", err)
		}
		c.Heal("a", "b")
		if r, err := a.CallTo[*testpb.Pong](ctx(t), e, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("after heal: %v %v", r, err)
		}
		// The process on b survived the partition; only the link was lost.
		if _, ok := b.Process(e.PID()); !ok {
			t.Fatal("process gone")
		}
		info := a.Info()
		if len(info.Links) == 0 || info.Links[0].Reconnects != 1 {
			t.Fatalf("links %+v", info.Links)
		}
	})
}

// Guards I22.
func TestKillAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h)}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		w, ch := watcher(t, a)

		silent, _ := b.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		}, proc.WithName("silent"))
		w.Monitor(silent)
		callErr := make(chan error, 1)
		go func() {
			_, err := a.CallTo[*testpb.Pong](t.Context(), silent, &testpb.Ping{})
			callErr <- err
		}()
		time.Sleep(100 * time.Millisecond)

		c.Kill("b")

		select {
		case err := <-callErr:
			if !errors.Is(err, proc.ErrNoConnection) {
				t.Fatalf("want ErrNoConnection, got %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("pending call not failed on node down")
		}
		if m := recv(t, ch); m.Down == nil || m.Down.PID != silent.PID() || m.Down.Reason != proc.ReasonNoConnection {
			t.Fatalf("got %+v", m.Down)
		}
		if err := a.SendTo(t.Context(), silent, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("send to dead node: %v", err)
		}

		b2 := c.Restart("b")
		if b2.ID().Incarnation == b.ID().Incarnation {
			t.Fatal("incarnation did not change")
		}
		spawnEcho(t, b2, proc.WithName("echo"))
		if r, err := a.CallTo[*testpb.Pong](ctx(t), proc.Named[*testpb.Ping]("b", "echo"), &testpb.Ping{N: 5}); err != nil || r.N != 6 {
			t.Fatalf("after restart: %v %v", r, err)
		}
		// The old PID names a process of the old incarnation: noproc, never a
		// delivery to whatever now has that id.
		w.Monitor(silent)
		if m := recv(t, ch); m.Down == nil || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("stale pid: %+v", m.Down)
		}
		if h.linkDowns.Load() == 0 {
			t.Fatal("OnLinkDown not called")
		}
	})
}

func TestLinkStatsAfterKill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		e, _ := c.Node("b").Spawn(echo)
		if _, err := a.CallTo[*testpb.Pong](ctx(t), e, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if links := a.Info().Links; len(links) != 2 || links[0].State != proc.LinkUp || links[0].Messages == 0 {
			t.Fatalf("%+v", links)
		}
		c.Kill("b")
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("links after kill: %+v", links)
		}
	})
}

// Dial reaches another service on a peer's server, as the node reaches the
// peer: through its resolver and dial options.
func TestDialReachesAPeersOtherServices(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithServices(func(_ *proc.Node, s *grpc.Server) {
			grpc_health_v1.RegisterHealthServer(s, health.NewServer())
		})}, "a", "b")
		cc, err := c.Node("a").Dial(t.Context(), "b")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cc.Close() }()
		r, err := grpc_health_v1.NewHealthClient(cc).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
		if err != nil || r.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("%v %v", r, err)
		}
	})
}

func TestDialAnUnknownPeer(t *testing.T) {
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Dial(t.Context(), "nowhere"); err == nil {
		t.Fatal("a peer the resolver does not know: want an error")
	}
}
