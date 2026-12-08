package proc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

func TestLocalTypedSendAndCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		e, _ := a.Spawn(echo)
		// Sending from outside any process: the Pong reply has nowhere to go, so
		// it is a dead letter, not an error.
		if err := e.Send(t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		// From inside a process the reply comes back to it.
		gotc := make(chan proc.Msg[proto.Message], 1)
		_, err := a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			if err := e.Send(p.Context(), p, &testpb.Ping{N: 41}); err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			gotc <- m
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		r, err := e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 9})
		if err != nil || r.N != 10 {
			t.Fatalf("call: %v %v", r, err)
		}
		got := recv(t, gotc)
		if pong, ok := got.Body.(*testpb.Pong); !ok || pong.N != 42 || got.From != e.PID() {
			t.Fatalf("got %+v", got)
		}
		if _, err := e.Call[*testpb.Ping](ctx(t), a, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrType) {
			t.Fatalf("reply typed wrongly should be ErrType, got %v", err)
		}
	})
}

// Guards I30.
func TestRemoteByPIDAndName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		e, err := b.Spawn(echo, proc.WithName("echo"))
		if err != nil {
			t.Fatal(err)
		}

		// Same API as local: the address points at another node.
		w, _ := watcher(t, a)
		if err := e.Send(w.Context(), w, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		r, err := proc.Named[*testpb.Ping]("b", "echo").Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 9})
		if err != nil || r.N != 10 {
			t.Fatalf("call by name: %v %v", r, err)
		}
		// A typed call from inside a process, reply type explicit, request
		// inferred. The test waits for it: the call must end before the test's
		// ctx does.
		called := make(chan string, 1)
		_, err = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			r, err := e.Call[*testpb.Pong](ctx(t), p, &testpb.Ping{N: 99})
			called <- fmt.Sprint(r.GetN(), " ", err)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := <-called; got != "100 <nil>" {
			t.Fatalf("process call: %s", got)
		}
		// Errors from handlers cross the wire.
		_, err = e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: -1})
		if re, ok := errors.AsType[*proc.RemoteError](err); !ok || re.Msg != "negative: -1" {
			t.Fatalf("want remote error, got %v", err)
		}
		// A sentinel a handler answers with is that sentinel on the caller's side.
		if _, err = e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: -2}); !errors.Is(err, errNegativeTwo) {
			t.Fatalf("want the handler's sentinel, got %v", err)
		}
		// Unknown process, by PID and by name.
		if _, err = proc.AddrOf[*testpb.Ping](proc.PID{Node: "b", Incarnation: e.PID().Incarnation, ID: 9999}).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("want ErrNoProc, got %v", err)
		}
		if _, err = proc.Named[*testpb.Ping]("b", "nope").Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("want ErrNoProc by name, got %v", err)
		}
		if peers := peersOf(a); len(peers) != 1 || peers[0] != "b" {
			t.Fatalf("peers %v", peers)
		}
	})
}

// echoAddr is an address with its protocol as methods, as a contract
// package writes one.
type echoAddr struct{ proc.Addr[*testpb.Ping] }

func (e echoAddr) Bump(ctx context.Context, from proc.Caller, n int64) (*testpb.Pong, error) {
	return e.Call[*testpb.Pong](ctx, from, &testpb.Ping{N: n})
}

func TestAddrCallAndSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		addr, err := b.Spawn(echo)
		if err != nil {
			t.Fatal(err)
		}
		e := echoAddr{addr}

		// A call from a node.
		if r, err := e.Bump(ctx(t), a, 9); err != nil || r.N != 10 {
			t.Fatalf("bump: %v %v", r, err)
		}
		if _, err := e.Bump(ctx(t), a, -1); err == nil {
			t.Fatal("want the handler's error")
		}
		if _, err := e.Call[*testpb.Ping](ctx(t), a, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrType) {
			t.Fatalf("reply typed wrongly should be ErrType, got %v", err)
		}

		probe, got := answering(t, b)
		tenant := proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"})

		// A send from a node.
		if err := probe.Send(tenant, a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if m := recv(t, got); m.From != a.PID() || m.IsCall() || m.Metadata["tenant"] != "acme" {
			t.Fatalf("send from node: %+v", m)
		}

		// From a process: what it inherited from the message it handles, and
		// what ctx adds.
		bumped := make(chan int64, 1)
		caller, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			ctx := proc.WithMetadata(t.Context(), proc.Metadata{"extra": "1"})
			if _, err := probe.Call[*testpb.Pong](ctx, p, &testpb.Ping{N: 1}); err != nil {
				return err
			}
			if err := probe.Send(ctx, p, &testpb.Ping{N: 1}); err != nil {
				return err
			}
			r, err := e.Bump(ctx, p, 41)
			if err != nil {
				return err
			}
			bumped <- r.N
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := caller.Send(tenant, a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		for _, call := range []bool{true, false} {
			m := recv(t, got)
			if m.From != caller.PID() || m.IsCall() != call || m.Metadata["tenant"] != "acme" || m.Metadata["extra"] != "1" {
				t.Fatalf("from process, call %v: %+v", call, m)
			}
		}
		select {
		case n := <-bumped:
			if n != 42 {
				t.Fatalf("bump from process: %d", n)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for the bump")
		}
	})
}

func TestAddrForms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pid := proc.PID{Node: "n", Incarnation: 3, ID: 7}
		byPID := proc.AddrOf[*testpb.Ping](pid)
		if byPID.PID() != pid || byPID.Node() != "n" || byPID.Name() != "" || byPID.String() != "<n.3.7>" {
			t.Fatalf("%v %v", byPID, byPID.PID())
		}
		byName := proc.AddrOf[*testpb.Ping](proc.Name{Node: "n", Name: "svc"})
		if byName.Name() != "svc" || byName.Node() != "n" || byName.String() != "{svc@n}" || byName.PID() != (proc.PID{Node: "n"}) {
			t.Fatalf("%v", byName)
		}
		if !(proc.PID{}).IsZero() || pid.IsZero() {
			t.Fatal("IsZero")
		}
		if (proc.Ref{Node: "n", ID: 4}).String() != "#n.4" || (proc.NodeID{Name: "n", Incarnation: 2}).String() != "n#2" {
			t.Fatal("String")
		}
		// A value outside the enum, as a peer or a newer Inspector may send, is
		// named by its number rather than a panic.
		if s := proc.State(255).String() + proc.LinkState(0).String() + proc.LinkState(9).String(); s != "State(255)LinkState(0)LinkState(9)" {
			t.Fatal(s)
		}
		if proc.StateIdle.String() != "idle" || proc.StateExiting.String() != "exiting" || proc.LinkUp.String() != "up" {
			t.Fatal("state strings")
		}
		if (&proc.RemoteError{Msg: "x"}).Error() != "x" || (&proc.ExitError{Reason: "r"}).Error() != "proc: exit: r" {
			t.Fatal("error strings")
		}
		le := &proc.LinkError{Peer: "b", Err: io.EOF}
		if !errors.Is(le, io.EOF) || !errors.Is(le, proc.ErrNoConnection) || !strings.Contains(le.Error(), "link to b") {
			t.Fatal("LinkError")
		}
		re := &proc.RemoteError{Msg: proc.ErrNoProc.Error()}
		if !errors.Is(re, proc.ErrNoProc) || errors.Is(re, proc.ErrType) {
			t.Fatal("RemoteError is the sentinel with its text, and no other")
		}
		full := proc.PID{Node: "n", Incarnation: 2, ID: 3}
		if proc.PIDFromProto(full.Proto()) != full || (proc.PID{}).Proto() != nil || !proc.PIDFromProto(nil).IsZero() {
			t.Fatal("PID to proto and back")
		}
	})
}

// Guards I14.
func TestTypeMismatchIsDeadLetter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		e, _ := b.Spawn(echo, proc.WithName("echo"))

		// A remote sender addresses the process with the wrong type.
		wrong := proc.Named[*testpb.Pong]("b", "echo")
		if err := wrong.Send(t.Context(), a, &testpb.Pong{N: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := wrong.Call[*testpb.Pong](ctx(t), a, &testpb.Pong{}); !errors.Is(err, proc.ErrType) {
			t.Fatalf("want ErrType, got %v", err)
		}
		// Locally too, through an untyped address.
		if err := proc.AddrOf[proto.Message](e.PID()).Send(t.Context(), b, &testpb.Pong{}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "3 dead letters", func() bool { return h.deadLetters.Load() >= 3 })
		if got := h.deadLetters.Load(); got != 3 {
			t.Fatalf("dead letters = %d, want 3", got)
		}
		if r := h.lastDead.Load(); r == nil || *r != proc.ReasonType {
			t.Fatalf("reason %v", r)
		}
		if b.Info().DeadLetters != 3 {
			t.Fatalf("node info dead letters = %d", b.Info().DeadLetters)
		}
		// The process is unharmed.
		if r, err := e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("%v %v", r, err)
		}
	})
}

// Guards I01.
func TestRemoteOrdering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		col, ch := collector(t, b)
		const N = 20000
		_, _ = a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			for i := range N {
				if err := col.Send(p.Context(), p, &testpb.Ping{N: int64(i)}); err != nil {
					return err
				}
			}
			return nil
		})
		for i := range N {
			if m := recv(t, ch); m.Body.(*testpb.Ping).N != int64(i) {
				t.Fatalf("out of order: want %d got %v", i, m.Body)
			}
		}
	})
}

func TestEncodeErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Invalid UTF-8 in a proto3 string cannot be marshalled.
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		bad := &testpb.Reserve{Id: "\xff"}
		col, _ := collector(t, b)
		if err := col.Send(t.Context(), a, bad); err == nil || !strings.Contains(err.Error(), "encode") {
			t.Fatalf("send: %v", err)
		}
		if _, err := col.Call[*testpb.Pong](ctx(t), a, bad); err == nil || !strings.Contains(err.Error(), "encode") {
			t.Fatalf("call: %v", err)
		}
		// A reply that cannot be encoded is reported to the replier.
		replyErr := make(chan error, 1)
		svc, _ := b.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			replyErr <- m.Reply(bad, nil)
			return nil
		})
		go func() { _, _ = svc.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}) }()
		if err := <-replyErr; err == nil || !strings.Contains(err.Error(), "encode") {
			t.Fatalf("reply: %v", err)
		}
	})
}

// A send or an exit to a target that names no node fails, and says so, even
// with a process of this node holding the name: only Wait takes such a target
// as this node's.
func TestATargetWithNoNodeFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		spawnEcho(t, a, proc.WithName("x"))
		if err := proc.Named[*testpb.Ping]("", "x").Send(t.Context(), a, &testpb.Ping{}); err == nil || err.Error() != "proc: {x@} names no node" {
			t.Fatalf("send: %v", err)
		}
		if err := a.Exit(t.Context(), proc.Name{Name: "x"}, "bye"); err == nil || err.Error() != "proc: {x@} names no node" {
			t.Fatalf("exit by name: %v", err)
		}
		if err := a.Exit(t.Context(), proc.PID{ID: 1}, "bye"); err == nil || err.Error() != "proc: <.0.1> names no node" {
			t.Fatalf("exit by PID: %v", err)
		}
		// Named as given, even a name that could not travel.
		if err := proc.Named[*testpb.Ping]("", "\xff").Send(t.Context(), a, &testpb.Ping{}); err == nil || err.Error() != "proc: {\xff@} names no node" {
			t.Fatalf("send to a name that cannot travel: %v", err)
		}
	})
}
