package proctest_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// A cluster can carry more than gRPC's 4 MiB default when configured to.
func TestClusterTakesMaxMessageSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		size := proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.MaxMessageSize = 8 << 20 })
		c := proctest.NewWith(t, []proctest.Option{size}, "a", "b")
		addr, err := c.Node("b").Spawn(func(p *proc.Process[*wrapperspb.BytesValue]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			return m.Reply(wrapperspb.Int64(int64(len(m.Body.GetValue()))), nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		big := wrapperspb.Bytes(make([]byte, 6<<20))
		r, err := addr.Call[*wrapperspb.Int64Value](t.Context(), c.Node("a"), big)
		if err != nil || r.GetValue() != 6<<20 {
			t.Fatalf("a 6 MiB call: %v, %v", r, err)
		}
	})
}

// Partition and Stop may run at once, over links in use: the race detector
// watches the state they share, and the watcher still hears the process go.
func TestPartitionWhileANodeStops(t *testing.T) {
	for i := range 5 {
		t.Run("", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				a, b := c.Node("a"), c.Node("b")
				echo, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
					for {
						m, err := p.Receive()
						if err != nil {
							return err
						}
						_ = m.Reply(m.Body, nil)
					}
				})
				if err != nil {
					t.Fatal(err)
				}
				downs := make(chan proc.Down, 1)
				called := make(chan error, 1)
				if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
					p.Monitor(echo)
					_, err := echo.Call[*testpb.Ping](context.Background(), p, &testpb.Ping{N: int64(i)})
					called <- err
					m, err := p.Receive()
					if err != nil {
						return err
					}
					downs <- *m.Down
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := <-called; err != nil { // the links are up both ways
					t.Fatal(err)
				}
				stopped := make(chan struct{})
				go func() {
					defer close(stopped)
					c.Stop("b")
				}()
				c.Partition("a", "b")
				<-stopped
				select {
				case d := <-downs:
					if d.Reason != proc.ReasonShutdown && d.Reason != proc.ReasonNoConnection {
						t.Fatalf("down: %+v", d)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("no Down")
				}
			})
		})
	}
}

// failTB records a Fatal instead of failing the test, and ends only the
// goroutine that called it, as Fatal does.
type failTB struct {
	testing.TB
	failed atomic.Bool
}

func (f *failTB) Helper()               {}
func (f *failTB) Fatal(...any)          { f.failed.Store(true); runtime.Goexit() }
func (f *failTB) Fatalf(string, ...any) { f.failed.Store(true); runtime.Goexit() }

// fails runs fn on a goroutine of its own, which a Fatal ends, and reports
// whether fn called Fatal.
func (f *failTB) fails(fn func()) bool {
	f.failed.Store(false)
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	<-done
	return f.failed.Swap(false)
}

// Asking for a node that is not running, stopping or killing one, or
// restarting one that is, fails the test and changes nothing; so does a Conn
// to a name that is no gRPC target.
func TestMisuseFailsTheTest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := &failTB{TB: t}
		c := proctest.NewWith(ft, nil, "a", "b")
		a := c.Node("a")
		c.Stop("b")
		for _, tc := range []struct {
			name string
			call func()
		}{
			{"Node of a stopped node", func() { c.Node("b") }},
			{"Node of an unknown node", func() { c.Node("x") }},
			{"Stop of a stopped node", func() { c.Stop("b") }},
			{"Stop of an unknown node", func() { c.Stop("x") }},
			{"Kill of a stopped node", func() { c.Kill("b") }},
			{"Kill of an unknown node", func() { c.Kill("x") }},
			{"Restart of a running node", func() { c.Restart("a") }},
			{"Conn to no gRPC target", func() { c.Conn("%") }},
		} {
			if !ft.fails(tc.call) {
				t.Errorf("%s: the test did not fail", tc.name)
			}
		}
		if c.Node("a") != a {
			t.Fatal("a is another node")
		}
		if b := c.Restart("b"); c.Node("b") != b {
			t.Fatal("b did not restart")
		}
	})
}

// stopped reports whether n is stopped: it spawns nothing.
func stopped(n *proc.Node) bool {
	_, err := n.Spawn(func(*proc.Process[proto.Message]) error { return nil })
	return errors.Is(err, proc.ErrNodeStopped)
}

// A node NewNode refuses fails the test, and those started before it are
// stopped when the test ends, as always.
func TestNewNodeRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := &failTB{TB: t}
		var started []*proc.Node
		// Registered before NewWith's, so it runs after the nodes stop.
		t.Cleanup(func() {
			if len(started) != 1 || !stopped(started[0]) {
				t.Errorf("%d nodes started; the first stopped: %v", len(started), len(started) > 0 && stopped(started[0]))
			}
		})
		refused := ft.fails(func() {
			proctest.NewWith(ft, []proctest.Option{
				proctest.WithConfig(func(name string, cfg *proc.Config) {
					if name == "b" {
						cfg.DialTimeout = -time.Second
					}
				}),
				proctest.WithServices(func(n *proc.Node, _ *grpc.Server) { started = append(started, n) }),
			}, "a", "b")
		})
		if !refused {
			t.Fatal("a Config NewNode refuses did not fail the test")
		}
	})
}

// refusing is a Membership that cannot be watched.
type refusing struct{}

func (refusing) Watch(context.Context) (<-chan proc.MemberEvent, error) {
	return nil, errors.New("registry out of reach")
}

// A node whose Start fails fails the test, and is stopped with its server:
// nothing of it runs on, and the name is free for a Restart.
func TestStartFailed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ft := &failTB{TB: t}
		var refuse bool
		var ( // the node and server of the last start
			last    *proc.Node
			lastSrv *grpc.Server
		)
		c := proctest.NewWith(ft, []proctest.Option{
			proctest.WithConfig(func(_ string, cfg *proc.Config) {
				if refuse {
					cfg.Membership = refusing{}
				}
			}),
			proctest.WithServices(func(n *proc.Node, s *grpc.Server) { last, lastSrv = n, s }),
		}, "a")
		first := c.Node("a")
		c.Stop("a")
		refuse = true
		if !ft.fails(func() { c.Restart("a") }) {
			t.Fatal("a Restart whose Start failed did not fail the test")
		}
		failed := last
		if failed == first {
			t.Fatal("the Restart made no node")
		}
		if !stopped(failed) {
			t.Fatal("the node that failed to start was not stopped")
		}
		// A server still running would serve this listener, not refuse it.
		if err := lastSrv.Serve(bufconn.Listen(1 << 10)); !errors.Is(err, grpc.ErrServerStopped) {
			t.Fatalf("the server of the node that failed to start: %v", err)
		}
		refuse = false
		if n := c.Restart("a"); n == failed || c.Node("a") != n {
			t.Fatal("a did not restart")
		}
	})
}

// healthy registers a health service on every node's server.
var healthy = proctest.WithServices(func(_ *proc.Node, s *grpc.Server) {
	grpc_health_v1.RegisterHealthServer(s, health.NewServer())
})

// check asks the server cc reaches for its health.
func check(ctx context.Context, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
	_, err := grpc_health_v1.NewHealthClient(cc).Check(ctx, &grpc_health_v1.HealthCheckRequest{}, opts...)
	return err
}

// Conn reaches a node's other services from outside the cluster, across a
// partition, and follows the node across Restart, which starts it once the
// connection has seen the old server stop: one connection per node, closed
// when the test ends.
func TestConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// seen has the state of cc as each start of a after the first begins.
		var cc *grpc.ClientConn
		var seen []connectivity.State
		starts := proctest.WithConfig(func(name string, _ *proc.Config) {
			if name == "a" && cc != nil {
				seen = append(seen, cc.GetState())
			}
		})
		c := proctest.NewWith(t, []proctest.Option{healthy, starts}, "a", "b")
		c.Partition("a", "b")
		cc = c.Conn("a")
		if err := check(t.Context(), cc); err != nil {
			t.Fatalf("across a partition: %v", err)
		}
		if c.Conn("a") != cc {
			t.Fatal("a second Conn to a is another connection")
		}
		c.Stop("a")
		if err := check(t.Context(), cc); status.Code(err) != codes.Unavailable {
			t.Fatalf("with a stopped: %v", err)
		}
		c.Restart("a")
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := check(ctx, cc, grpc.WaitForReady(true)); err != nil {
			t.Fatalf("after Restart: %v", err)
		}
		// With no call while a was down, the call right after Restart dials
		// the new node.
		c.Kill("a")
		c.Restart("a")
		if err := check(t.Context(), cc); err != nil {
			t.Fatalf("right after Kill and Restart: %v", err)
		}
		c.Stop("a")
		c.Restart("a")
		if err := check(t.Context(), cc); err != nil {
			t.Fatalf("right after Stop and Restart: %v", err)
		}
		if slices.Contains(seen, connectivity.Ready) {
			t.Fatalf("a started again while cc was on the old server: %v", seen)
		}
	})
}

// A killed node dials no one, as a crashed node sends nothing: a dial it
// makes after Kill is refused, its peer running and reachable.
func TestKilledNodeDialsNoOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{healthy}, "a", "b")
		a := c.Node("a")
		c.Kill("a")
		cc, err := a.Dial(t.Context(), "b")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cc.Close() }()
		if err := check(t.Context(), cc); status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "proctest: a was killed") {
			t.Fatalf("a dial of the killed node: %v", err)
		}
		if err := check(t.Context(), c.Conn("b")); err != nil {
			t.Fatalf("b from outside: %v", err)
		}
	})
}

// DialOptions, with the address the Resolver gives, reach a node's server
// from a connection made outside any node, across a partition.
func TestDialOptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{healthy}, "a", "b")
		c.Partition("a", "b")
		addr, err := c.Resolver().Resolve(t.Context(), "b")
		if err != nil {
			t.Fatal(err)
		}
		cc, err := grpc.NewClient(addr, c.DialOptions()...)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cc.Close() }()
		if err := check(t.Context(), cc); err != nil {
			t.Fatal(err)
		}
	})
}

// Two Restarts of one node at once: one starts it, the other fails, and no
// node is left running that the cluster does not know of.
func TestRestartTwiceAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var restarting atomic.Bool
		var arrived sync.WaitGroup
		gate := make(chan struct{})
		ft := &failTB{TB: t}
		c := proctest.NewWith(ft, []proctest.Option{proctest.WithConfig(func(string, *proc.Config) {
			if restarting.Load() {
				arrived.Done()
				<-gate
			}
		})}, "a")
		c.Stop("a")
		restarting.Store(true)
		arrived.Add(2)
		nodes := make(chan *proc.Node, 2)
		var wg sync.WaitGroup
		for range 2 {
			wg.Go(func() { nodes <- c.Restart("a") }) // a failed Restart sends nothing
		}
		arrived.Wait() // both are past the check that a is not running
		close(gate)
		wg.Wait()
		close(nodes)
		var started []*proc.Node
		for n := range nodes {
			started = append(started, n)
		}
		if len(started) != 1 || !ft.failed.Load() || c.Node("a") != started[0] {
			t.Fatalf("started %d nodes; the other failed: %v", len(started), ft.failed.Load())
		}
	})
}
