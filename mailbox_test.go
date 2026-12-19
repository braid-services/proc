package proc_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// Guards I49.
func TestTrimMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		done := make(chan bool, 1)
		_, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			defer close(done)
			for range 2 {
				for i := range int64(2) {
					if err := p.Addr().Send(t.Context(), p, &testpb.Ping{N: i}); err != nil {
						return err
					}
				}
				for i := range int64(2) {
					if p.TrimMailbox() {
						return fmt.Errorf("trimmed with %d queued", 2-i)
					}
					m, err := p.ReceiveTimeout(0)
					if err != nil || m.Body.N != i {
						return fmt.Errorf("want %d, got %v, %v", i, m.Body, err)
					}
				}
				for range 2 { // already empty the second time
					if !p.TrimMailbox() {
						return errors.New("empty mailbox not trimmed")
					}
				}
			}
			done <- true
			return nil
		}, proc.WithMailboxLimit(2))
		if err != nil {
			t.Fatal(err)
		}
		if !<-done {
			t.Fatal("trim changed delivery or misreported the queue")
		}
	})
}

// Guards I16.
func TestMailboxLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")

		// gated monitors victim, then takes nothing until gate opens.
		victim, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error { _, err := p.Receive(); return err })
		if err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		got := make(chan proc.Msg[*testpb.Ping], 8)
		gated, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			p.Monitor(victim)
			<-gate
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m
				if m.IsCall() {
					_ = m.Reply(&testpb.Pong{N: m.Body.N}, nil)
				}
			}
		}, proc.WithMailboxLimit(2))
		if err != nil {
			t.Fatal(err)
		}
		for n := range int64(2) {
			if err := gated.Send(t.Context(), b, &testpb.Ping{N: n + 1}); err != nil {
				t.Fatal(err)
			}
		}

		// A full mailbox refuses messages and calls, local or remote; a send
		// still succeeds, its message a dead letter.
		if err := gated.Send(t.Context(), b, &testpb.Ping{N: 10}); err != nil {
			t.Fatal(err)
		}
		if err := gated.Send(t.Context(), a, &testpb.Ping{N: 11}); err != nil {
			t.Fatal(err)
		}
		for _, from := range []*proc.Node{b, a} {
			_, err := gated.Call[*testpb.Pong](ctx(t), from, &testpb.Ping{N: 12})
			if _, remote := errors.AsType[*proc.RemoteError](err); !errors.Is(err, proc.ErrMailboxFull) || remote {
				t.Fatalf("call from %s: %v", from.ID().Name, err)
			}
		}
		synctest.Wait()
		if got := b.Info().DeadLetters; got != 4 {
			t.Fatalf("dead letters = %d, want 4", got)
		}
		if r := h.lastDead.Load(); r == nil || *r != proc.ReasonMailboxFull {
			t.Fatalf("reason %v", r)
		}

		// A Down gets in all the same, and counts.
		_ = victim.Send(t.Context(), b, &testpb.Ping{})
		synctest.Wait()
		info, _ := b.Process(gated.PID())
		if info.Mailbox.Limit != 2 || info.Mailbox.Depth != 3 {
			t.Fatalf("mailbox %+v, want limit 2, depth 3", info.Mailbox)
		}

		// Once the process takes them, there is room again.
		close(gate)
		for _, want := range []int64{1, 2} {
			if m := recv(t, got); m.Body.N != want {
				t.Fatalf("got %v, want %d", m.Body, want)
			}
		}
		if m := recv(t, got); m.Down == nil || m.Down.PID != victim.PID() {
			t.Fatalf("want victim's Down, got %+v", m)
		}
		if r, err := gated.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 20}); err != nil || r.N != 20 {
			t.Fatalf("%v %v", r, err)
		}
		recv(t, got)
		noMore(t, got)
	})
}

func TestMailboxFullFromAHandlerIsItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		// A handler that passes a downstream ErrMailboxFull on has run: its
		// caller gets a RemoteError, not the refusal that was never handled.
		relay, err := c.Node("b").Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Reply(nil, proc.ErrMailboxFull)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, from := range []*proc.Node{c.Node("b"), c.Node("a")} {
			_, err := relay.Call[*testpb.Pong](ctx(t), from, &testpb.Ping{N: 1})
			if _, answered := errors.AsType[*proc.RemoteError](err); !answered || !errors.Is(err, proc.ErrMailboxFull) {
				t.Fatalf("from %s: %v", from.ID().Name, err)
			}
		}
	})
}

func TestNegativeMailboxLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		if _, err := n.Spawn(echo, proc.WithMailboxLimit(-1)); err == nil {
			t.Fatal("spawned with a negative mailbox limit")
		}
	})
}

// A mailbox limit of one holds one message: the next is a dead letter, and
// a call fails.
func TestAMailboxLimitOfOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a").Node("a")
		release := make(chan struct{})
		defer close(release)
		addr, err := a.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil }, proc.WithMailboxLimit(1))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
		}
		if r := h.lastDead.Load(); h.deadLetters.Load() != 1 || r == nil || *r != proc.ReasonMailboxFull {
			t.Fatalf("%d dead letters", h.deadLetters.Load())
		}
		if _, err := addr.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrMailboxFull) {
			t.Fatal(err)
		}
	})
}

// A mailbox's info says what waits in it, how long the oldest has, and the
// most it held at once, which stays once it is taken.
func TestMailboxInfo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		release := make(chan struct{})
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			select {
			case <-release:
			case <-p.Context().Done():
				return nil
			}
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		info, _ := a.Process(addr.PID())
		if m := info.Mailbox; m.Depth != 3 || m.Peak != 3 || m.OldestAge != time.Second {
			t.Fatalf("waiting: %+v", m)
		}
		close(release)
		synctest.Wait()
		info, _ = a.Process(addr.PID())
		if m := info.Mailbox; m.Depth != 0 || m.Peak != 3 || m.OldestAge != 0 {
			t.Fatalf("taken: %+v", m)
		}
	})
}

// A Down that Demonitor took back counts in the mailbox until Receive passes
// over it, and then neither there nor as received. One Receive here passes
// over two: one as it starts, one as it looks for the next item. A Down
// received counts as received.
func TestADownTakenBackLeavesTheMailboxUnreceived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		monitored, sent, checked, done := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		defer close(done) // a failure lets the process end
		took := make(chan error, 1)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			refs := []proc.Ref{
				p.Monitor(proc.Name{Node: "a", Name: "nobody"}),
				p.Monitor(proc.Name{Node: "a", Name: "nobody either"}),
			}
			close(monitored)
			<-sent
			for _, ref := range refs {
				p.Demonitor(ref)
			}
			m, err := p.Receive()
			if err == nil && m.Down != nil {
				err = fmt.Errorf("received the Down of %v, taken back", m.Down.Ref)
			}
			took <- err
			<-checked
			p.Monitor(proc.Name{Node: "a", Name: "nobody at all"})
			if m, err = p.Receive(); err == nil && m.Down == nil {
				err = fmt.Errorf("received %v, not the Down", m.Body)
			}
			took <- err
			<-done
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-monitored
		synctest.Wait() // both Downs queued, before the Ping
		if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if info, _ := a.Process(addr.PID()); info.Mailbox.Depth != 3 {
			t.Fatalf("%d queued, want two Downs and a Ping", info.Mailbox.Depth)
		}
		close(sent)
		if err := <-took; err != nil {
			t.Fatal(err)
		}
		if info, _ := a.Process(addr.PID()); info.Mailbox.Depth != 0 || info.Received != 1 {
			t.Fatalf("depth %d, %d received; want 0 and the Ping", info.Mailbox.Depth, info.Received)
		}
		close(checked)
		if err := <-took; err != nil {
			t.Fatal(err)
		}
		if info, _ := a.Process(addr.PID()); info.Mailbox.Depth != 0 || info.Received != 2 {
			t.Fatalf("depth %d, %d received; want 0, and the Ping and the Down", info.Mailbox.Depth, info.Received)
		}
	})
}

// isExit reports whether err is the exit asked with reason.
func isExit(err error, reason string) bool {
	ee, ok := errors.AsType[*proc.ExitError](err)
	return ok && ee.Reason == reason
}

// A process told to exit hears of it before what was queued, whatever ended
// it, and once: it can then take its mail, what came since included, with no
// second exit ahead of it, and hears of the exit again when there is none.
// Guards I48.
func TestAnExitComesBeforeQueuedMail(t *testing.T) {
	for name, end := range map[string]func(*proc.Node, proc.Addr[*testpb.Ping], proc.PID) error{
		"exit": func(n *proc.Node, addr proc.Addr[*testpb.Ping], _ proc.PID) error {
			return n.Exit(context.Background(), addr, "bye")
		},
		"link": func(n *proc.Node, _ proc.Addr[*testpb.Ping], linked proc.PID) error {
			return n.Exit(context.Background(), linked, "bye")
		},
		"stop": func(n *proc.Node, _ proc.Addr[*testpb.Ping], _ proc.PID) error {
			return n.Stop(context.Background())
		},
	} {
		for how, receive := range map[string]func(*proc.Process[*testpb.Ping]) (proc.Msg[*testpb.Ping], error){
			"Receive": (*proc.Process[*testpb.Ping]).Receive,
			"ReceiveTimeout": func(p *proc.Process[*testpb.Ping]) (proc.Msg[*testpb.Ping], error) {
				return p.ReceiveTimeout(time.Minute)
			},
			"ReceiveTimeout(0)": func(p *proc.Process[*testpb.Ping]) (proc.Msg[*testpb.Ping], error) { return p.ReceiveTimeout(0) },
		} {
			t.Run(name+"/"+how, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n := lone(t, proc.Config{})
					linked := spawnEcho(t, n)
					ready, got := make(chan struct{}), make(chan string, 8)
					addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
						p.Link(linked)
						close(ready)
						<-p.Context().Done()
						for i := range int64(5) {
							m, err := receive(p)
							switch {
							case err == nil:
								got <- fmt.Sprint(m.Body.GetN())
							case errors.Is(err, context.Cause(p.Context())):
								got <- "exit"
							default:
								got <- err.Error()
							}
							if i == 0 {
								_ = p.SendTo(p.PID(), &testpb.Ping{N: 3})
								_ = p.Exit(p.PID(), "again")
							}
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
					<-ready
					for i := range int64(2) {
						if err := addr.Send(t.Context(), n, &testpb.Ping{N: i + 1}); err != nil {
							t.Fatal(err)
						}
					}
					if err := end(n, addr, linked.PID()); err != nil {
						t.Fatal(err)
					}
					for _, want := range []string{"exit", "1", "2", "3", "exit"} {
						if g := within(t, got, want); g != want {
							t.Fatalf("got %q, want %q", g, want)
						}
					}
				})
			})
		}
	}
}

// A process waiting in Receive that finds both mail and an exit as it wakes
// hears of the exit first: here an inspect function, which runs inside the
// wait, is overtaken by both.
// Guards I48.
func TestAWaitingProcessHearsOfItsExitBeforeMail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		got := make(chan error, 1)
		var addr proc.Addr[*testpb.Ping]
		addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.Receive()
			got <- err
			return nil
		}, proc.WithInspect(func() map[string]string {
			_ = addr.Send(context.Background(), n, &testpb.Ping{N: 1})
			_ = n.Exit(context.Background(), addr, "bye")
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // it waits in Receive
		if _, err := n.Inspect(t.Context(), addr.PID()); err != nil {
			t.Fatal(err)
		}
		if err := within(t, got, "exit"); !isExit(err, "bye") {
			t.Fatalf("got %v", err)
		}
	})
}

// A process linked to one that ends hears of its own exit before what that one
// sent it last; one that traps exits gets the message, then the Exited.
// Guards I48.
func TestALinksExitAndItsTargetsLastMessage(t *testing.T) {
	for trap, want := range map[bool][]string{
		false: {"exit: normal", "1"},
		true:  {"1", "exited: normal"},
	} {
		t.Run(fmt.Sprintf("trap=%v", trap), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := lone(t, proc.Config{})
				got := make(chan string, 2)
				if _, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
					p.SetTrapExit(trap)
					if _, err := p.Spawn(func(c *proc.Process[*testpb.Ping]) error {
						return c.SendTo(c.Parent(), &testpb.Ping{N: 1})
					}, proc.LinkChild()); err != nil {
						return err
					}
					synctest.Wait() // the child has ended
					for range 2 {
						switch m, err := p.Receive(); {
						case isExit(err, proc.ReasonNormal):
							got <- "exit: normal"
						case err != nil:
							got <- err.Error()
						case m.Exited != nil:
							got <- "exited: " + m.Exited.Reason
						default:
							got <- fmt.Sprint(m.Body.GetN())
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for _, w := range want {
					if g := within(t, got, w); g != w {
						t.Fatalf("got %q, want %q", g, w)
					}
				}
			})
		})
	}
}

// Mail left behind by a process that returns its exit is dead letters, and
// its calls fail as to a process that is gone.
func TestMailLeftBehindByAnExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var h recorder
		n := lone(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		events := h.listen()
		gate := make(chan struct{})
		addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-gate
			return echo(p)
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := addr.Send(t.Context(), n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		called := make(chan error, 1)
		go func() {
			_, err := addr.Call[*testpb.Ping](context.Background(), n, &testpb.Ping{N: 2})
			called <- err
		}()
		synctest.Wait()
		if err := n.Exit(t.Context(), addr, "bye"); err != nil {
			t.Fatal(err)
		}
		close(gate)
		for range 2 {
			if ev := nextEvent(t, events, "dead-letter"); ev.reason != proc.ReasonNoProc {
				t.Fatalf("got %+v", ev)
			}
		}
		if err := within(t, called, "the call's error"); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("the call: %v", err)
		}
	})
}

// A process told to exit while ReceiveTimeout waits hears of the exit, even
// when the deadline passed first: here an inspect function, which runs
// inside the wait, outlasts the deadline, and the exit comes after it.
func TestReceiveTimeoutReportsAnExitOverItsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		got := make(chan error, 1)
		var addr proc.Addr[*testpb.Ping]
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.ReceiveTimeout(time.Second)
			got <- err
			return nil
		}, proc.WithInspect(func() map[string]string {
			time.Sleep(2 * time.Second)
			_ = a.Exit(context.Background(), addr, "bye")
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // it waits in ReceiveTimeout
		if _, err := a.Inspect(t.Context(), addr.PID()); err != nil {
			t.Fatal(err)
		}
		if err := <-got; !isExit(err, "bye") {
			t.Fatalf("got %v", err)
		}
	})
}

// A process's local sends to itself and its receives allocate nothing,
// and neither do sends that inherit the metadata of the message it handles:
// counted over a round once both of its mailbox's buffers have grown.
func TestALocalSendAndReceiveAllocateNothing(t *testing.T) {
	const sends = 1000
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	// The test's goroutine waits on allocs, unbounded, for the counts
	// are of every goroutine: a timer of its own would show in them.
	allocs := make(chan [2]uint64, 1)
	if _, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		defer close(allocs) // with no counts if it fails
		self, ping, bg := p.Addr(), &testpb.Ping{}, context.Background()
		send := func() {
			for range sends {
				_ = self.Send(bg, p, ping)
			}
		}
		take := func() {
			for range sends {
				_, _ = p.Receive()
			}
		}
		count := func(f func()) uint64 {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			f()
			runtime.ReadMemStats(&after)
			return after.Mallocs - before.Mallocs
		}
		for range 2 { // the producers' buffer grows, then the other
			send()
			take()
		}
		plain := count(func() { send(); take() })
		if err := self.Send(proc.WithMetadata(bg, proc.Metadata{"k": "v"}), p, ping); err != nil {
			return err
		}
		if _, err := p.Receive(); err != nil {
			return err
		}
		inherited := count(send) // each inherits k
		take()
		allocs <- [2]uint64{plain, inherited}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got, ok := <-allocs
	if !ok {
		t.Fatal("the process ended before it counted")
	}
	for i, what := range []string{"sends and receives", "sends inheriting metadata"} {
		if got[i] != 0 {
			t.Errorf("%s: %d allocations over %d", what, got[i], sends)
		}
	}
}
