package proc_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// Guards I14, I42.
func TestAContextCarriesItsProcessAndSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sink, got := collector(t, a)
		type seen struct {
			self, viaMsg *proc.Process[proto.Message]
			pid, sender  proc.PID
		}
		seenCh := make(chan seen, 1)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ctx, cancel := m.Context(p.Context())
			defer cancel()
			seenCh <- seen{proc.Self(p.Context()), proc.Self(ctx), p.PID(), proc.Sender(ctx)}
			// Self is the process: it sends as it.
			return sink.Send(ctx, proc.Self(ctx), &testpb.Ping{N: 1})
		})
		if err != nil {
			t.Fatal(err)
		}
		// The sender is a process on another node.
		from, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if err := addr.Send(p.Context(), p, &testpb.Ping{}); err != nil {
				return err
			}
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		s := within(t, seenCh, "handler")
		if s.self == nil || s.self.PID() != s.pid || s.viaMsg != s.self {
			t.Fatalf("Self: %v and %v, of process %v", s.self, s.viaMsg, s.pid)
		}
		if !s.self.Accepts(&testpb.Ping{}) || s.self.Accepts(&testpb.Pong{}) {
			t.Fatal("Self of a Ping process must accept Ping but not Pong")
		}
		if s.sender != from.PID() {
			t.Fatalf("Sender is %v, not %v", s.sender, from.PID())
		}
		if m := recv(t, got); m.From != s.pid {
			t.Fatalf("a send as Self comes from %v, not %v", m.From, s.pid)
		}
		// From outside any process, the sender is the node.
		plain, cancel := (proc.Msg[proto.Message]{From: a.PID()}).Context(t.Context())
		defer cancel()
		if proc.Sender(plain) != a.PID() || proc.Self(plain) != nil {
			t.Fatalf("a node's message: Sender %v, Self %v", proc.Sender(plain), proc.Self(plain))
		}
		if proc.Self(t.Context()) != nil || !proc.Sender(t.Context()).IsZero() {
			t.Fatal("a context of no process or message")
		}
		// Self of such a context sends nothing, nor does a nil Caller, and
		// each says why.
		for _, none := range []proc.Caller{proc.Self(t.Context()), nil} {
			if err := sink.Send(t.Context(), none, &testpb.Ping{}); err == nil || !strings.Contains(err.Error(), "nil Caller") {
				t.Fatalf("a send by %#v: %v", none, err)
			}
			if _, err := sink.Call[*testpb.Ping](t.Context(), none, &testpb.Ping{}); err == nil || !strings.Contains(err.Error(), "nil Caller") {
				t.Fatalf("a call by %#v: %v", none, err)
			}
		}
	})
}

type hookKey string

// Guards I42.
func TestOnContextHooksMakeTheHandlersContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var order []string
		hook := func(name string) proc.Hooks {
			return proc.Hooks{OnContext: func(ctx context.Context, md proc.Metadata) context.Context {
				order = append(order, name)
				if proc.MetadataFrom(ctx)["trace"] != md["trace"] || proc.Sender(ctx).IsZero() {
					t.Errorf("%s: a context without the message's metadata or sender", name)
				}
				if _, ok := ctx.Deadline(); ok {
					t.Errorf("%s: the deadline is set before the hooks", name)
				}
				return context.WithValue(ctx, hookKey(name), md["trace"])
			}}
		}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(hook("first"), hook("second"))}, "a")
		a := c.Node("a")
		type seen struct {
			first, second any
			deadline      bool
		}
		seenCh := make(chan seen, 1)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ctx, cancel := m.Context(p.Context())
			defer cancel()
			_, deadline := ctx.Deadline()
			seenCh <- seen{ctx.Value(hookKey("first")), ctx.Value(hookKey("second")), deadline}
			return m.Reply(&testpb.Ping{}, nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(proc.WithMetadata(t.Context(), proc.Metadata{"trace": "t1"}), time.Minute)
		defer cancel()
		if _, err := addr.Call[*testpb.Ping](ctx, a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		s := within(t, seenCh, "handler")
		if s.first != "t1" || s.second != "t1" || !s.deadline {
			t.Fatalf("the handler's context: %+v", s)
		}
		if strings.Join(order, ",") != "first,second" {
			t.Fatalf("hooks ran %v", order)
		}
	})
}

// Guards I17.
func TestNoAdmitRefusesEveryPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "b" { // a node alone, which a's Resolver knows
				cfg.Admit, cfg.Resolver = nil, nil
			}
		})}, "a", "b")
		err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), c.Node("a"), &testpb.Ping{})
		if !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), `node "b" admits no peer`) {
			t.Fatalf("a node with no Admit let a peer in: %v", err)
		}
	})
}

// A message with no metadata and no deadline costs Msg.Context one
// allocation, its context, whatever metadata the parent carries.
func TestMsgContextAllocatesOnce(t *testing.T) {
	parent := proc.WithMetadata(context.Background(), proc.Metadata{"a": "1"})
	var m proc.Msg[proto.Message]
	if n := testing.AllocsPerRun(100, func() { _, _ = m.Context(parent) }); n != 1 {
		t.Fatalf("Msg.Context allocated %v times, want 1", n)
	}
}
