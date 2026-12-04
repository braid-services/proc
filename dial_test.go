package proc_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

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
		if resolves.Load() != dials || slices.Contains(peersOf(a), "c") {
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
		a := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			resolves.Add(1)
			return "", errors.New("unreachable")
		})})
		if err := proc.AddrOf[*testpb.Ping](proc.PID{}).Send(t.Context(), a, &testpb.Ping{}); err == nil || errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("got %v", err)
		}
		synctest.Wait()
		if resolves.Load() != 0 || len(a.Info().Links) != 0 {
			t.Fatalf("%d dials, links %+v", resolves.Load(), a.Info().Links)
		}
	})
}

// Config.DialTimeout defaults to 5s: a dial whose peer does not resolve
// gives up then.
func TestDialTimeoutDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var waited time.Duration
		n := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			waited = time.Since(start)
			return "", ctx.Err()
		})})
		if err := proc.AddrOf[*testpb.Ping](proc.PID{Node: "b", Incarnation: 1, ID: 1}).Send(context.Background(), n, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("send: %v", err)
		}
		if waited != 5*time.Second {
			t.Fatalf("the dial gave up after %v", waited)
		}
	})
}

// A Resolver that runs out the dial's time says so.
func TestNoAddressWithinDialTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := lone(t, proc.Config{DialTimeout: time.Second, Resolver: proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		})})
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "no address within DialTimeout (1s)") {
			t.Fatalf("got %v", err)
		}
	})
}

func TestDialFailsWithTheResolversError(t *testing.T) {
	errNoAddr := errors.New("no address")
	n := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) { return "", errNoAddr })})
	if cc, err := n.Dial(t.Context(), "b"); !errors.Is(err, errNoAddr) || cc != nil {
		t.Fatalf("got %v, %v", cc, err)
	}
}

// A Hello is an envelope of kind Hello, whatever else carries one.
func TestAHelloIsOfItsKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frame := &procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_EXIT, Hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: 1}}}}
		a := nodeAgainst(t, &fakePeer{hello: frame}, time.Second)
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "expected Hello") {
			t.Fatalf("got %v", err)
		}
	})
}

// refusing is a codec registered as "refusing", which decodes nothing.
type refusing struct{}

func (refusing) Name() string                         { return "refusing" }
func (refusing) Marshal(any) (mem.BufferSlice, error) { return nil, errors.New("refusing") }
func (refusing) Unmarshal(mem.BufferSlice, any) error { return errors.New("refusing") }

func init() { encoding.RegisterCodecV2(refusing{}) }

// A link is proto whatever content-subtype DialOptions set for other calls,
// even one the peer's server has a codec of its own for.
func TestALinkIsProtoWhateverSubtypeDialOptionsSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
			dial := cfg.DialOptions
			cfg.DialOptions = func(peer string) []grpc.DialOption {
				return append(dial(peer), grpc.WithDefaultCallOptions(grpc.CallContentSubtype("refusing")))
			}
		})}, "a", "b")
		e, _ := c.Node("b").Spawn(echo)
		if _, err := e.Call[*testpb.Pong](t.Context(), c.Node("a"), &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
	})
}
