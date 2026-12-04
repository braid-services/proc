package proc_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// spawned is a call a spawner took, the child it spawned for it with the
// watch its caller asked for, or why the spawn failed. The test answers it.
type spawned struct {
	m     proc.Msg[*testpb.Ping]
	child proc.PID
	err   error
}

// spawner spawns child for every call it takes, with the watch the call's
// caller asked for, and hands the call over to be answered.
func spawner(t *testing.T, n *proc.Node, child func(*proc.Process[*testpb.Ping]) error) (proc.Addr[*testpb.Ping], <-chan spawned) {
	t.Helper()
	ch := make(chan spawned, 8)
	addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			a, err := p.Spawn(child, proc.WatchedBy(m))
			ch <- spawned{m, a.PID(), err}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return addr, ch
}

// called is what a CallMonitor or CallLink returned.
type called struct {
	resp *testpb.Pong
	ref  proc.Ref
	err  error
}

// callMonitor calls to with CallMonitor, as w, from a goroutine of its own:
// the test answers the call meanwhile.
func callMonitor(ctx context.Context, w *proc.Process[proto.Message], to proc.Addr[*testpb.Ping]) <-chan called {
	ch := make(chan called, 1)
	go func() {
		resp, ref, err := to.CallMonitor[*testpb.Pong](ctx, w, &testpb.Ping{N: 1})
		ch <- called{resp, ref, err}
	}()
	return ch
}

// callLink is callMonitor with CallLink.
func callLink(ctx context.Context, w *proc.Process[proto.Message], to proc.Addr[*testpb.Ping]) <-chan called {
	ch := make(chan called, 1)
	go func() {
		resp, err := to.CallLink[*testpb.Pong](ctx, w, &testpb.Ping{N: 1})
		ch <- called{resp: resp, err: err}
	}()
	return ch
}

// early exits at once, before its spawner can answer for it.
func early(*proc.Process[*testpb.Ping]) error { return errors.New("early") }

// A call's caller monitors the process the callee spawns for it from before
// that process runs, on the callee's node or another: however soon it exits,
// the Down comes after the answer, with the real reason. A call that fails
// leaves no monitor behind, and no Down comes of it.
// Guards I21.
func TestCallMonitor(t *testing.T) {
	for _, node := range []string{"a", "b"} {
		t.Run(node, func(t *testing.T) {
			setup := func(t *testing.T, child func(*proc.Process[*testpb.Ping]) error) (*proc.Node, *proc.Process[proto.Message], <-chan proc.Msg[proto.Message], proc.Addr[*testpb.Ping], <-chan spawned) {
				c := proctest.New(t, "a", "b")
				w, got := watcher(t, c.Node("a"))
				to, spawns := spawner(t, c.Node(node), child)
				return c.Node(node), w, got, to, spawns
			}
			down := func(t *testing.T, got <-chan proc.Msg[proto.Message], ref proc.Ref, pid proc.PID, reason string) {
				t.Helper()
				if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != pid || m.Down.Reason != reason {
					t.Fatalf("got %+v, want the Down of %v with %q", m.Down, pid, reason)
				}
			}
			t.Run("exits after the answer", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n, w, got, to, spawns := setup(t, echo)
					res := callMonitor(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					if s.err != nil {
						t.Fatal(s.err)
					}
					_ = s.m.Reply(&testpb.Pong{N: 7}, nil)
					r := within(t, res, "answer")
					if r.err != nil || r.resp.GetN() != 7 || r.ref.Node != "a" {
						t.Fatalf("%+v", r)
					}
					waitWatchers(t, n, s.child, 1)
					_ = proc.AddrOf[*testpb.Ping](s.child).Send(ctx(t), w, &testpb.Ping{N: -100})
					down(t, got, r.ref, s.child, "boom")
				})
			})
			t.Run("exits before the answer", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n, w, got, to, spawns := setup(t, early)
					res := callMonitor(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					eventually(t, "the child to exit", func() bool { _, ok := n.Process(s.child); return !ok })
					synctest.Wait() // its Down has reached the caller's node, and waits there
					noMore(t, got)
					_ = s.m.Reply(&testpb.Pong{}, nil)
					r := within(t, res, "answer")
					if r.err != nil {
						t.Fatal(r.err)
					}
					down(t, got, r.ref, s.child, "early") // not noproc
				})
			})
			t.Run("demonitor", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n, w, got, to, spawns := setup(t, echo)
					res := callMonitor(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					_ = s.m.Reply(&testpb.Pong{}, nil)
					w.Demonitor(within(t, res, "answer").ref)
					waitWatchers(t, n, s.child, 0)
					_ = proc.AddrOf[*testpb.Ping](s.child).Send(ctx(t), w, &testpb.Ping{N: 0})
					noMore(t, got)
				})
			})
			// An error answer takes the monitor back, and a Down that came
			// before it is dropped: the error says the call failed.
			for _, before := range []bool{false, true} {
				name := map[bool]string{false: "error answer", true: "error answer after the child exited"}[before]
				t.Run(name, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						child := echo
						if before {
							child = early
						}
						n, w, got, to, spawns := setup(t, child)
						res := callMonitor(ctx(t), w, to)
						s := within(t, spawns, "spawn")
						if before {
							eventually(t, "the child to exit", func() bool { _, ok := n.Process(s.child); return !ok })
							synctest.Wait()
						}
						_ = s.m.Reply(nil, errNegativeTwo)
						if r := within(t, res, "answer"); !errors.Is(r.err, errNegativeTwo) || r.ref != (proc.Ref{}) {
							t.Fatalf("%+v", r)
						}
						if !before {
							waitWatchers(t, n, s.child, 0)
							_ = proc.AddrOf[*testpb.Ping](s.child).Send(ctx(t), w, &testpb.Ping{N: 0})
						}
						noMore(t, got)
					})
				})
			}
			// An answer the caller cannot take is ErrType, and the monitor
			// the callee placed is taken back.
			t.Run("answer of another type", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n, w, got, to, spawns := setup(t, echo)
					res := callMonitor(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					_ = s.m.Reply(&testpb.Ping{}, nil)
					if r := within(t, res, "answer"); !errors.Is(r.err, proc.ErrType) {
						t.Fatal(r.err)
					}
					waitWatchers(t, n, s.child, 0)
					noMore(t, got)
				})
			})
			// A caller that gives up takes no monitor: the child's Down, when
			// it comes, is dropped.
			t.Run("caller gives up", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					_, w, got, to, spawns := setup(t, echo)
					short, cancel := context.WithCancel(ctx(t))
					res := callMonitor(short, w, to)
					s := within(t, spawns, "spawn")
					cancel()
					if r := within(t, res, "answer"); !errors.Is(r.err, context.Canceled) {
						t.Fatal(r.err)
					}
					_ = s.m.Reply(&testpb.Pong{}, nil)
					_ = proc.AddrOf[*testpb.Ping](s.child).Send(ctx(t), w, &testpb.Ping{N: 0})
					noMore(t, got)
				})
			})
			// The callee's exit answers ErrNoProc, which takes the monitor
			// back.
			t.Run("callee exits", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					n, w, got, to, spawns := setup(t, echo)
					res := callMonitor(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					_ = w.Exit(to, "killed")
					if r := within(t, res, "answer"); !errors.Is(r.err, proc.ErrNoProc) {
						t.Fatal(r.err)
					}
					waitWatchers(t, n, s.child, 0)
					noMore(t, got)
				})
			})
		})
	}
}

// A callee that places no monitor answers with none: the caller's monitor is
// Down at once, with noproc, as a monitor of nothing is.
func TestCallMonitorOfNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		w, got := watcher(t, c.Node("a"))
		to, _ := answering(t, c.Node("b"))
		_, ref, err := to.CallMonitor[*testpb.Pong](ctx(t), w, &testpb.Ping{})
		if err != nil {
			t.Fatal(err)
		}
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != (proc.PID{Node: "b"}) || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// Only a process can watch: from the node, or from a process that has
// exited, nothing is called.
func TestCallMonitorNeedsAProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		to, got := answering(t, a)
		if _, _, err := to.CallMonitor[*testpb.Pong](ctx(t), a, &testpb.Ping{}); err == nil {
			t.Fatal("a node monitors")
		}
		if _, err := to.CallLink[*testpb.Pong](ctx(t), a, &testpb.Ping{}); err == nil {
			t.Fatal("a node links")
		}
		w, _ := watcher(t, a)
		_ = a.Exit(ctx(t), w.PID(), "killed")
		eventually(t, "the process to exit", func() bool { _, ok := a.Process(w.PID()); return !ok })
		if _, _, err := to.CallMonitor[*testpb.Pong](ctx(t), w, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatal(err)
		}
		noMore(t, got)
	})
}

// A process that exits while its call waits, made from another goroutine,
// monitors nothing once the answer comes. The monitor the callee placed stays
// until the child exits, and its Down goes nowhere.
func TestCallMonitorOfAnExitedCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		w, _ := watcher(t, c.Node("a"))
		to, spawns := spawner(t, c.Node("b"), echo)
		res := callMonitor(context.WithoutCancel(ctx(t)), w, to)
		s := within(t, spawns, "spawn")
		_ = c.Node("a").Exit(ctx(t), w.PID(), "killed")
		eventually(t, "the caller to exit", func() bool { _, ok := c.Node("a").Process(w.PID()); return !ok })
		_ = s.m.Reply(&testpb.Pong{}, nil)
		if r := within(t, res, "answer"); r.err != nil {
			t.Fatal(r.err)
		}
		_ = proc.AddrOf[*testpb.Ping](s.child).Send(ctx(t), c.Node("b"), &testpb.Ping{N: 0})
		eventually(t, "the child to exit", func() bool { _, ok := c.Node("b").Process(s.child); return !ok })
		if info := c.Node("a").Info(); info.DeadLetters != 0 {
			t.Fatalf("%d dead letters", info.DeadLetters)
		}
	})
}

// When the link to the callee's node breaks before the answer, the call
// fails and no Down comes of it; once the answer has come, the Down does,
// with noconnection.
func TestCallMonitorAcrossABrokenLink(t *testing.T) {
	t.Run("before the answer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b")
			w, got := watcher(t, c.Node("a"))
			to, spawns := spawner(t, c.Node("b"), echo)
			res := callMonitor(ctx(t), w, to)
			within(t, spawns, "spawn")
			c.Node("a").Disconnect("b")
			if r := within(t, res, "answer"); !errors.Is(r.err, proc.ErrNoConnection) {
				t.Fatal(r.err)
			}
			noMore(t, got)
		})
	})
	t.Run("after the answer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b")
			w, got := watcher(t, c.Node("a"))
			to, spawns := spawner(t, c.Node("b"), echo)
			res := callMonitor(ctx(t), w, to)
			s := within(t, spawns, "spawn")
			_ = s.m.Reply(&testpb.Pong{}, nil)
			r := within(t, res, "answer")
			c.Node("a").Disconnect("b")
			if m := recv(t, got); m.Down == nil || m.Down.Ref != r.ref || m.Down.PID != s.child || m.Down.Reason != proc.ReasonNoConnection {
				t.Fatalf("%+v", m.Down)
			}
		})
	})
}

// CallLink links the caller to the process the callee spawns for it, from
// before that process runs: its exit ends the caller, or reaches it as an
// Exited, however soon it comes.
// Guards I31.
func TestCallLink(t *testing.T) {
	for _, node := range []string{"a", "b"} {
		t.Run(node, func(t *testing.T) {
			t.Run("ends the caller", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := proctest.New(t, "a", "b")
					w, _, reason := observed(t, c.Node("a"))
					to, spawns := spawner(t, c.Node(node), echo)
					res := callLink(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					_ = s.m.Reply(&testpb.Pong{}, nil)
					if r := within(t, res, "answer"); r.err != nil {
						t.Fatal(r.err)
					}
					_ = c.Node(node).Exit(ctx(t), s.child, "done")
					if got := reason(); got != "done" {
						t.Fatal(got)
					}
				})
			})
			t.Run("exits before the answer", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := proctest.New(t, "a", "b")
					w, got := watcher(t, c.Node("a"))
					w.SetTrapExit(true)
					to, spawns := spawner(t, c.Node(node), early)
					res := callLink(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					eventually(t, "the child to exit", func() bool { _, ok := c.Node(node).Process(s.child); return !ok })
					synctest.Wait()
					_ = s.m.Reply(&testpb.Pong{}, nil)
					if r := within(t, res, "answer"); r.err != nil {
						t.Fatal(r.err)
					}
					if m := recv(t, got); m.Exited == nil || m.Exited.PID != s.child || m.Exited.Reason != "early" {
						t.Fatalf("%+v", m.Exited)
					}
				})
			})
		})
	}
	// A link to a process that was linked to already is the same link: its
	// exit arrives once.
	t.Run("once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := proctest.New(t, "a").Node("a")
			w, got := watcher(t, a)
			w.SetTrapExit(true)
			target := spawnEcho(t, a)
			w.Link(target)
			to, calls := held(t, a)
			res := callLink(ctx(t), w, to)
			m := within(t, calls, "call")
			if err := m.Watch(target.PID()); err != nil {
				t.Fatal(err)
			}
			waitWatchers(t, a, target.PID(), 2)
			_ = m.Reply(&testpb.Pong{}, nil)
			if r := within(t, res, "answer"); r.err != nil {
				t.Fatal(r.err)
			}
			waitWatchers(t, a, target.PID(), 1)
			_ = target.Send(ctx(t), a, &testpb.Ping{N: 0})
			if m := recv(t, got); m.Exited == nil || m.Exited.PID != target.PID() {
				t.Fatalf("%+v", m)
			}
			noMore(t, got)
		})
	})
	// A callee that places no link answers with none: the caller is linked
	// to nothing, which ends it with noproc.
	t.Run("to nothing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b")
			w, _, reason := observed(t, c.Node("a"))
			to, _ := answering(t, c.Node("b"))
			if _, err := to.CallLink[*testpb.Pong](ctx(t), w, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			if got := reason(); got != proc.ReasonNoProc {
				t.Fatal(got)
			}
		})
	})
}

// An exit whose reason is empty, of a child that returned an error with no
// text before its spawner answered, still reaches the caller once the call
// worked: a Down, or an Exited, with the empty reason.
// Guards I21, I31.
func TestAWatchedExitWithAnEmptyReason(t *testing.T) {
	silent := func(*proc.Process[*testpb.Ping]) error { return errors.New("") }
	for _, node := range []string{"a", "b"} {
		for _, link := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s link %v", node, link), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := proctest.New(t, "a", "b")
					w, got := watcher(t, c.Node("a"))
					w.SetTrapExit(true)
					to, spawns := spawner(t, c.Node(node), silent)
					call := callMonitor
					if link {
						call = callLink
					}
					res := call(ctx(t), w, to)
					s := within(t, spawns, "spawn")
					eventually(t, "the child to exit", func() bool { _, ok := c.Node(node).Process(s.child); return !ok })
					synctest.Wait() // its Down has reached the caller's node, and waits there
					_ = s.m.Reply(&testpb.Pong{}, nil)
					if r := within(t, res, "answer"); r.err != nil {
						t.Fatal(r.err)
					}
					m := recv(t, got)
					switch {
					case link && (m.Exited == nil || m.Exited.PID != s.child || m.Exited.Reason != ""):
						t.Fatalf("got %+v, want the Exited of %v", m, s.child)
					case !link && (m.Down == nil || m.Down.PID != s.child || m.Down.Reason != ""):
						t.Fatalf("got %+v, want the Down of %v", m, s.child)
					}
				})
			})
		}
	}
}

// held hands over the calls it takes, unanswered.
func held(t *testing.T, n *proc.Node) (proc.Addr[*testpb.Ping], <-chan proc.Msg[*testpb.Ping]) {
	t.Helper()
	ch := make(chan proc.Msg[*testpb.Ping], 8)
	addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ch <- m
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return addr, ch
}

// Msg.Watch places the caller's monitor on a process that runs, the callee
// itself included, and refuses what it cannot place.
func TestMsgWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		w, got := watcher(t, a)
		to, calls := held(t, b)
		target := spawnEcho(t, b)
		other := spawnEcho(t, a)

		res := callMonitor(ctx(t), w, to)
		m := within(t, calls, "call")
		for _, pid := range []proc.PID{
			{Node: "b", Incarnation: b.ID().Incarnation, ID: 424242}, // no such process
			other.PID(), // of another node
		} {
			if err := m.Watch(pid); !errors.Is(err, proc.ErrNoProc) {
				t.Fatalf("%v: %v", pid, err)
			}
		}
		if err := m.Watch(target.PID()); err != nil {
			t.Fatal(err)
		}
		if err := m.Watch(target.PID()); err == nil {
			t.Fatal("a watch placed twice")
		}
		_ = m.Reply(&testpb.Pong{}, nil)
		ref := within(t, res, "answer").ref
		if err := m.Watch(target.PID()); err == nil {
			t.Fatal("a watch placed for a call answered already")
		}
		_ = target.Send(ctx(t), a, &testpb.Ping{N: 0})
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != target.PID() || m.Down.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", m.Down)
		}

		// The callee itself.
		res = callMonitor(ctx(t), w, to)
		m = within(t, calls, "call")
		if err := m.Watch(to.PID()); err != nil {
			t.Fatal(err)
		}
		_ = m.Reply(&testpb.Pong{}, nil)
		ref = within(t, res, "answer").ref
		_ = b.Exit(ctx(t), to, "gone")
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != to.PID() || m.Down.Reason != "gone" {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// Msg.Watch takes the lock of the process it watches: a Wait on that process
// from outside any process, which holds no node lock, writes its watchers
// too. The race detector tells, when the Wait comes first, as it nearly
// always does: nothing orders the two, or it would not.
func TestMsgWatchBesideAWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		w, got := watcher(t, a)
		to, calls := held(t, a)
		target := spawnEcho(t, a)
		waited := make(chan error, 1)
		go func() {
			reason, err := a.Wait(ctx(t), target.PID())
			if err == nil && reason != proc.ReasonNormal {
				err = fmt.Errorf("exited with %q", reason)
			}
			waited <- err
		}()
		res := callMonitor(ctx(t), w, to)
		m := within(t, calls, "call")
		if err := m.Watch(target.PID()); err != nil {
			t.Fatal(err)
		}
		_ = m.Reply(&testpb.Pong{}, nil)
		ref := within(t, res, "answer").ref
		_ = target.Send(ctx(t), a, &testpb.Ping{N: 0})
		if err := within(t, waited, "wait"); err != nil && !errors.Is(err, proc.ErrNoProc) { // too late
			t.Fatalf("waited: %v", err)
		}
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// Placing a watch is for a call whose caller asked for one: a plain message
// is refused, and a call that asked for none places nothing.
func TestWatchOfWhatAskedNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		to, calls := held(t, a)
		target := spawnEcho(t, a)

		_ = to.Send(ctx(t), a, &testpb.Ping{})
		m := within(t, calls, "message")
		if err := m.Watch(target.PID()); !errors.Is(err, proc.ErrNotCall) {
			t.Fatal(err)
		}
		if _, err := a.Spawn(echo, proc.WatchedBy(m)); !errors.Is(err, proc.ErrNotCall) {
			t.Fatal(err)
		}

		go func() { _, _ = to.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}) }()
		m = within(t, calls, "call")
		if err := m.Watch(target.PID()); err != nil {
			t.Fatal(err)
		}
		child, err := a.Spawn(echo, proc.WatchedBy(m))
		if err != nil {
			t.Fatal(err)
		}
		for _, pid := range []proc.PID{target.PID(), child.PID()} {
			if info, _ := a.Process(pid); info.Watchers != 0 {
				t.Fatalf("%v has %d watchers", pid, info.Watchers)
			}
		}
		_ = m.Reply(&testpb.Pong{}, nil)
	})
}

// WatchedBy places a watch once, for a call not answered yet, held by a
// process of the spawning node: a spawn that cannot place it fails, and one
// that fails otherwise places none.
func TestWatchedByRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		w, got := watcher(t, a)
		to, calls := held(t, a)
		spawnEcho(t, a, proc.WithName("taken"))

		res := callMonitor(ctx(t), w, to)
		m := within(t, calls, "call")
		if _, err := b.Spawn(echo, proc.WatchedBy(m)); err == nil {
			t.Fatal("a watch placed on another node than the call's")
		}
		if _, err := a.Spawn(echo, proc.WatchedBy(m), proc.WithName("taken")); !errors.Is(err, proc.ErrNameTaken) {
			t.Fatal(err)
		}
		// Node.Spawn: the call is held by a process that is not the parent.
		child, err := a.Spawn(echo, proc.WatchedBy(m))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Spawn(echo, proc.WatchedBy(m)); err == nil {
			t.Fatal("a watch placed twice")
		}
		_ = m.Reply(&testpb.Pong{}, nil)
		ref := within(t, res, "answer").ref
		if _, err := a.Spawn(echo, proc.WatchedBy(m)); err == nil {
			t.Fatal("a watch placed for a call answered already")
		}
		_ = child.Send(ctx(t), a, &testpb.Ping{N: 0})
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID != child.PID() {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// A CallMonitor of a global name whose holder places no monitor is Down at
// once, with noproc, on the holder's node.
func TestCallMonitorOfAGlobalIsDownOnItsHoldersNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := &globals{}
		c := proctest.NewWith(t, withGlobals(names), "a", "b")
		names.set("ledger", spawnEcho(t, c.Node("b")).PID())
		w, got := watcher(t, c.Node("a"))
		g := proc.AddrOf[*testpb.Ping](proc.Global{Name: "ledger"})
		r, ref, err := g.CallMonitor[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1})
		if err != nil || r.GetN() != 2 {
			t.Fatalf("%v %v", r, err)
		}
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID.Node != "b" || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// A monitor that a CallMonitor brings is a monitor even of a process its
// caller is linked to already: only a second link is the same link. Its
// exit is both an Exited and a Down.
func TestCallMonitorOfALinkedProcessMonitors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		w := spawnEcho(t, a)
		h, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			return m.Reply(&testpb.Pong{}, m.Watch(w.PID()))
		})
		if err != nil {
			t.Fatal(err)
		}
		refs, got := make(chan proc.Ref, 1), make(chan proc.Msg[proto.Message], 4)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(w)
			_, ref, err := h.CallMonitor[*testpb.Pong](p.Context(), p, &testpb.Ping{})
			if err != nil {
				return err
			}
			refs <- ref
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m
			}
		}); err != nil {
			t.Fatal(err)
		}
		ref := within(t, refs, "the call's answer")
		if err := w.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
			t.Fatal(err)
		}
		var exited, down bool
		for range 2 {
			switch m := recv(t, got); {
			case m.Exited != nil && m.Exited.PID == w.PID():
				exited = true
			case m.Down != nil && m.Down.Ref == ref:
				down = true
			}
		}
		if !exited || !down {
			t.Fatalf("exited %v, down %v", exited, down)
		}
	})
}

// A call's watch that waits for its answer ends early only with the
// callee's node: here the callee is local, and another peer's end while the
// call waits leaves the monitor its answer brings in place.
func TestAnotherPeersEndLeavesACallsWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		a := c.Node("a")
		far := spawnEcho(t, c.Node("c"))
		if _, err := far.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		answer := make(chan struct{})
		h, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			<-answer
			if err := m.Reply(&testpb.Pong{}, m.Watch(p.PID())); err != nil {
				return err
			}
			_, err = p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		refs, got := make(chan proc.Ref, 1), make(chan proc.Msg[proto.Message], 4)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			_, ref, err := h.CallMonitor[*testpb.Pong](p.Context(), p, &testpb.Ping{})
			if err != nil {
				return err
			}
			refs <- ref
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m
			}
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // h holds the call
		c.Kill("c")
		close(answer)
		ref := within(t, refs, "the call's answer")
		synctest.Wait()
		if len(got) != 0 {
			t.Fatalf("before h exits: %+v", <-got)
		}
		if err := h.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", m)
		}
	})
}

// CallLink returns the reply, typed, and ErrType for a reply of another type.
func TestCallLinkReturnsTheReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		w, _ := watcher(t, a)
		w.SetTrapExit(true) // echo links to nothing: an Exited, not w's end
		to := spawnEcho(t, a)
		if r, err := to.CallLink[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil || r.GetN() != 2 {
			t.Fatalf("%v %v", r, err)
		}
		if _, err := to.CallLink[*testpb.Ping](ctx(t), w, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrType) {
			t.Fatal(err)
		}
	})
}

// A plain Call asks for no watch: Msg.Watch does nothing for it, where for
// a CallMonitor's it refuses a process that does not exist with ErrNoProc.
func TestACallAsksForNoWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		h, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Reply(&testpb.Pong{}, m.Watch(proc.PID{}))
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		w, _ := watcher(t, a)
		if _, err := proc.AddrOf[*testpb.Ping](h.PID()).Call[*testpb.Pong](t.Context(), w, &testpb.Ping{}); err != nil {
			t.Fatalf("Call: %v", err)
		}
		_, _, err = h.CallMonitor[*testpb.Pong](t.Context(), w, &testpb.Ping{})
		if _, ok := errors.AsType[*proc.RemoteError](err); !ok || !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("CallMonitor: %v, want the handler's ErrNoProc", err)
		}
	})
}

// A call from the node asks its callee for no watch: the callee's Watch
// places none.
func TestACallFromTheNodeAsksForNoWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		e, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Watch(p.Addr().PID())
				_ = m.Reply(&testpb.Pong{}, nil)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if info, _ := n.Process(e.PID()); info.Watchers != 0 {
			t.Fatalf("%d watchers", info.Watchers)
		}
	})
}

// Stop fails a call still open on a process that outlives it, and takes
// back the watch its caller asked for, placed on another process that
// outlives it too.
func TestStopTakesBackTheWatchOfACallItFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		defer close(release)
		watched, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil })
		if err != nil {
			t.Fatal(err)
		}
		holder, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if err := m.Watch(watched.PID()); err != nil {
				return err
			}
			<-release
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		caller, _ := watcher(t, n)
		failed := make(chan error, 1)
		go func() {
			_, _, err := holder.CallMonitor[*testpb.Pong](context.Background(), caller, &testpb.Ping{})
			failed <- err
		}()
		synctest.Wait()
		if info, _ := n.Process(watched.PID()); info.Watchers != 1 {
			t.Fatalf("%d watchers before Stop", info.Watchers)
		}
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := n.Stop(stop); err == nil {
			t.Fatal("Stop waited for processes that do not exit")
		}
		if err := <-failed; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatal(err)
		}
		if info, ok := n.Process(watched.PID()); !ok || info.Watchers != 0 {
			t.Fatalf("%d watchers after Stop", info.Watchers)
		}
	})
}
