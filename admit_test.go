package proc_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// admitted is a cluster of a and b, with opts, in which b admits a's link
// with pol.
func admitted(t *testing.T, pol proc.Policy, opts ...proctest.Option) *proctest.Cluster {
	t.Helper()
	return proctest.NewWith(t, append(opts, proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == "b" {
			cfg.Admit = func(_ context.Context, peer proc.NodeID) (proc.Policy, error) {
				if peer.Name == "a" {
					return pol, nil
				}
				return nil, nil
			}
		}
	})), "a", "b")
}

// deadLetter waits for the next dead letter on events and checks its reason.
func deadLetter(t *testing.T, events <-chan heard, reason string) {
	t.Helper()
	if ev := nextEvent(t, events, "dead-letter"); ev.reason != reason {
		t.Fatalf("dead letter %q, want %q", ev.reason, reason)
	}
}

// A peer whose Policy lets it send to, call and monitor the ledger, and do
// nothing else, reaches the ledger by name or PID, and nothing else: what it
// may not reach does not exist for it.
// Guards I17.
func TestAPolicyJudgesByName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		ledgerOnly := func(op proc.Op, name string) bool { return name == "ledger" && op != proc.OpExit }
		c := admitted(t, ledgerOnly, hooksOn("b", r.hooks()))
		a, b := c.Node("a"), c.Node("b")
		ledger := spawnEcho(t, b, proc.WithName("ledger"))
		spawnEcho(t, b, proc.WithName("secret"))
		anon := spawnEcho(t, b)
		events := r.listen()
		call := func(to proc.Addr[*testpb.Ping]) error {
			_, err := to.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1})
			return err
		}

		if err := call(proc.Named[*testpb.Ping]("b", "ledger")); err != nil {
			t.Fatalf("ledger by name: %v", err)
		}
		if err := call(proc.AddrOf[*testpb.Ping](ledger.PID())); err != nil {
			t.Fatalf("ledger by PID: %v", err)
		}
		if err := call(proc.Named[*testpb.Ping]("b", "secret")); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("secret: %v", err)
		}
		deadLetter(t, events, proc.ReasonDenied)
		if err := call(proc.AddrOf[*testpb.Ping](anon.PID())); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a process without a name: %v", err)
		}
		deadLetter(t, events, proc.ReasonDenied)
		gone := proc.PID{Node: "b", Incarnation: ledger.PID().Incarnation, ID: 1 << 40}
		if err := call(proc.AddrOf[*testpb.Ping](gone)); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a process that does not exist: %v", err)
		}
		deadLetter(t, events, proc.ReasonNoProc)

		if err := proc.AddrOf[*testpb.Ping](proc.Name{Node: "b", Name: "secret"}).Send(ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		deadLetter(t, events, proc.ReasonDenied)

		// An exit is refused even of an exported process: the call after it,
		// on the same link, finds the ledger running.
		if err := a.Exit(ctx(t), ledger.PID(), "stop"); err != nil {
			t.Fatal(err)
		}
		deadLetter(t, events, proc.ReasonDenied)
		if err := call(ledger); err != nil {
			t.Fatalf("ledger after an exit: %v", err)
		}

		p, downs := watcher(t, a)
		p.Monitor(proc.Name{Node: "b", Name: "secret"})
		if m := recv(t, downs); m.Down == nil || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("monitor of secret: %+v", m)
		}
		deadLetter(t, events, proc.ReasonDenied)
		ref := p.Monitor(ledger.PID())
		waitWatchers(t, b, ledger.PID(), 1)
		p.Demonitor(ref)
		waitWatchers(t, b, ledger.PID(), 0)
	})
}

// Replies and Downs on a link a Policy judges always pass: they answer what
// the node that admitted the link asked.
// Guards I17.
func TestPolicyLetsAnswersThrough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := admitted(t, func(proc.Op, string) bool { return false })
		a, b := c.Node("a"), c.Node("b")
		target := spawnEcho(t, a)
		if r, err := target.Call[*testpb.Pong](ctx(t), b, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("call to a: %v, %v", r, err)
		}
		p, downs := watcher(t, b)
		p.Monitor(target.PID())
		waitWatchers(t, a, target.PID(), 1)
		if err := target.Send(ctx(t), a, &testpb.Ping{N: 0}); err != nil {
			t.Fatal(err)
		}
		if m := recv(t, downs); m.Down == nil || m.Down.Reason != proc.ReasonNormal {
			t.Fatalf("down: %+v", m)
		}
	})
}

// A Policy sees each kind of request, and the name of the process it is for.
// Guards I17.
func TestPolicySeesOps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := make(chan string, 8)
		c := admitted(t, func(op proc.Op, name string) bool {
			seen <- op.String() + " " + name
			return true
		})
		a, b := c.Node("a"), c.Node("b")
		addr, _ := collector(t, b)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			<-p.Context().Done()
			return nil
		}, proc.WithName("x")); err != nil {
			t.Fatal(err)
		}
		x := proc.Name{Node: "b", Name: "x"}
		if err := proc.AddrOf[*testpb.Ping](addr.PID()).Send(ctx(t), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if got := within(t, seen, "send"); got != "send " {
			t.Fatalf("got %q", got)
		}
		go func() {
			_, _ = proc.AddrOf[*testpb.Ping](x).Call[*testpb.Pong](context.Background(), a, &testpb.Ping{})
		}()
		if got := within(t, seen, "call"); got != "call x" {
			t.Fatalf("got %q", got)
		}
		p, _ := watcher(t, a)
		p.Monitor(x)
		if got := within(t, seen, "monitor"); got != "monitor x" {
			t.Fatalf("got %q", got)
		}
		if err := a.Exit(ctx(t), x, "stop"); err != nil {
			t.Fatal(err)
		}
		if got := within(t, seen, "exit"); got != "exit x" {
			t.Fatalf("got %q", got)
		}
	})
}

func TestOpString(t *testing.T) {
	for op, want := range map[proc.Op]string{
		proc.OpSend: "send", proc.OpCall: "call", proc.OpMonitor: "monitor",
		proc.OpExit: "exit", proc.Op(9): "op(9)",
	} {
		if got := op.String(); got != want {
			t.Errorf("%d: %q, want %q", op, got, want)
		}
	}
}

// DialOptions gives each peer its own options, for the node's link and for
// Dial: here a dialer that fails, for b only.
func TestDialOptionsByPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name != "a" {
				return
			}
			inMemory := cfg.DialOptions
			cfg.DialOptions = func(peer string) []grpc.DialOption {
				if peer != "b" {
					return inMemory(peer)
				}
				return slices.Concat(inMemory(peer), []grpc.DialOption{grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return nil, errors.New("b's own dialer")
				})})
			}
		})}, "a", "b", "c")
		a := c.Node("a")
		if err := proc.AddrOf[*testpb.Ping](proc.Name{Node: "b", Name: "x"}).Send(ctx(t), a, &testpb.Ping{}); err == nil || !strings.Contains(err.Error(), "b's own dialer") {
			t.Fatalf("to b: %v", err)
		}
		if err := proc.AddrOf[*testpb.Ping](proc.Name{Node: "c", Name: "x"}).Send(ctx(t), a, &testpb.Ping{}); err != nil {
			t.Fatalf("to c: %v", err)
		}
		cc, err := a.Dial(ctx(t), "b")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cc.Close() }()
		if _, err := procv1.NewNodeClient(cc).Link(ctx(t)); err == nil || !strings.Contains(err.Error(), "b's own dialer") {
			t.Fatalf("Dial to b: %v", err)
		}
	})
}

// No DialOptions, or none for a peer, is no options: gRPC refuses to dial
// without transport credentials, for the node's link and for Dial.
func TestNoDialOptions(t *testing.T) {
	for _, opts := range []func(string) []grpc.DialOption{nil, func(string) []grpc.DialOption { return nil }} {
		n, err := proc.NewNode(proc.Config{Name: "a", Admit: proc.AdmitAll, Resolver: proc.StaticResolver{"b": "passthrough:///b"}, DialOptions: opts})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		const want = "no transport security set" // gRPC's words
		err = proc.AddrOf[*testpb.Ping](proc.Name{Node: "b", Name: "x"}).Send(t.Context(), n, &testpb.Ping{})
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || !le.Unsent || !strings.Contains(err.Error(), want) {
			t.Fatalf("nil %v: to b: %v", opts == nil, err)
		}
		if _, err := n.Dial(t.Context(), "b"); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("nil %v: Dial to b: %v", opts == nil, err)
		}
		_ = n.Stop(context.Background())
	}
}

// The zero Op is none of the ops a Policy judges.
func TestTheZeroOpIsNoOp(t *testing.T) {
	ops := []proc.Op{proc.OpSend, proc.OpCall, proc.OpMonitor, proc.OpExit}
	if slices.Contains(ops, 0) || len(slices.Compact(slices.Sorted(slices.Values(ops)))) != len(ops) {
		t.Fatal(ops)
	}
	if s := proc.Op(0).String(); s != "op(0)" {
		t.Error(s)
	}
}
