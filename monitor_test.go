package proc_test

import (
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// Guards I21, I22.
func TestMonitorReasons(t *testing.T) {
	type watching = *proc.Process[proto.Message]
	setup := func(t *testing.T) (a, b *proc.Node, w watching, ch <-chan proc.Msg[proto.Message]) {
		c := proctest.New(t, "a", "b")
		w, ch = watcher(t, c.Node("a"))
		return c.Node("a"), c.Node("b"), w, ch
	}
	cases := []struct {
		name   string
		kill   func(w watching, e proc.Addr[*testpb.Ping])
		reason string
	}{
		{"normal", func(w watching, e proc.Addr[*testpb.Ping]) { _ = e.Send(w.Context(), w, &testpb.Ping{N: 0}) }, proc.ReasonNormal},
		{"error", func(w watching, e proc.Addr[*testpb.Ping]) { _ = e.Send(w.Context(), w, &testpb.Ping{N: -100}) }, "boom"},
		{"panic", func(w watching, e proc.Addr[*testpb.Ping]) { _ = e.Send(w.Context(), w, &testpb.Ping{N: -200}) }, "panic: kaboom"},
		{"goexit", func(w watching, e proc.Addr[*testpb.Ping]) { _ = e.Send(w.Context(), w, &testpb.Ping{N: -300}) }, "goexit"},
		{"exit", func(w watching, e proc.Addr[*testpb.Ping]) { _ = w.Exit(e, "killed") }, "killed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, b, w, ch := setup(t)
				e, _ := b.Spawn(echo)
				ref := w.Monitor(e)
				// A call round-trips on the same link, so the monitor is installed first.
				if _, err := e.Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
					t.Fatal(err)
				}
				tc.kill(w, e)
				m := recv(t, ch)
				if m.Down == nil || m.Down.Ref != ref || m.Down.PID != e.PID() || m.Down.Reason != tc.reason {
					t.Fatalf("got %+v, want reason %q", m.Down, tc.reason)
				}
			})
		})
	}
	t.Run("noproc", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, b, w, ch := setup(t)
			ref := w.Monitor(proc.PID{Node: "b", Incarnation: b.ID().Incarnation, ID: 424242})
			m := recv(t, ch)
			if m.Down == nil || m.Down.Ref != ref || m.Down.Reason != proc.ReasonNoProc {
				t.Fatalf("got %+v", m.Down)
			}
		})
	})
	t.Run("stale incarnation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, b, w, ch := setup(t)
			e, _ := b.Spawn(echo)
			old := e.PID()
			old.Incarnation--
			w.Monitor(old)
			if m := recv(t, ch); m.Down == nil || m.Down.Reason != proc.ReasonNoProc {
				t.Fatalf("got %+v", m.Down)
			}
		})
	})
	t.Run("by name", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, b, w, ch := setup(t)
			e, _ := b.Spawn(echo, proc.WithName("named"))
			ref := w.Monitor(proc.Name{Node: "b", Name: "named"})
			if _, err := e.Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			_ = e.Send(w.Context(), w, &testpb.Ping{N: 0})
			if m := recv(t, ch); m.Down == nil || m.Down.Ref != ref || m.Down.PID != e.PID() || m.Down.Name != "named" {
				t.Fatalf("got %+v", m.Down)
			}
		})
	})
	t.Run("by name, node lost", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, b, w, ch := setup(t)
			e, _ := b.Spawn(echo, proc.WithName("lost"))
			ref := w.Monitor(proc.Name{Node: "b", Name: "lost"})
			if _, err := e.Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			a.Disconnect("b")
			// Which process held the name is unknown here: only the name is.
			if m := recv(t, ch); m.Down == nil || m.Down.Ref != ref || m.Down.Name != "lost" || m.Down.PID != (proc.PID{Node: "b"}) || m.Down.Reason != proc.ReasonNoConnection {
				t.Fatalf("got %+v", m.Down)
			}
			if info, ok := a.Process(w.PID()); !ok || info.Monitors != 0 { // fired, so gone
				t.Fatalf("monitors left: %d (found %v)", info.Monitors, ok)
			}
		})
	})
}

// Demonitor removes the watcher on the target's side, however the monitor
// was placed and wherever the target runs; and no Down follows.
func TestDemonitor(t *testing.T) {
	for _, node := range []string{"a", "b"} {
		for _, kind := range []string{"pid", "name", "named", "addr-of-pid", "addr-of-name"} {
			t.Run(node+"/"+kind, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c := proctest.New(t, "a", "b")
					a := c.Node("a")
					target := c.Node(node)
					name := "e-" + node + "-" + kind
					e, err := target.Spawn(echo, proc.WithName(name))
					if err != nil {
						t.Fatal(err)
					}
					to := map[string]proc.Target{
						"pid":          e.PID(),
						"name":         proc.Name{Node: node, Name: name},
						"named":        proc.Named[*testpb.Ping](node, name),
						"addr-of-pid":  proc.AddrOf[*testpb.Ping](e.PID()),
						"addr-of-name": proc.AddrOf[*testpb.Ping](proc.Name{Node: node, Name: name}),
					}[kind]
					w, ch := watcher(t, a)
					ref := w.Monitor(to)
					waitWatchers(t, target, e.PID(), 1)
					w.Demonitor(ref)
					waitWatchers(t, target, e.PID(), 0)
					_ = e.Send(w.Context(), w, &testpb.Ping{N: 0}) // echo exits on 0
					select {
					case m := <-ch:
						t.Fatalf("unexpected %+v", m)
					case <-time.After(150 * time.Millisecond):
					}
				})
			})
		}
	}
}

// A watcher that exits holding monitors removes their watchers on the
// target's side, by PID and by name.
func TestExitDemonitors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		e, _ := b.Spawn(echo, proc.WithName("x"))
		w, _ := watcher(t, a)
		w.Monitor(e.PID())
		w.Monitor(proc.Name{Node: "b", Name: "x"})
		waitWatchers(t, b, e.PID(), 2)
		_ = a.Exit(t.Context(), w.PID(), "bye")
		waitWatchers(t, b, e.PID(), 0)
	})
}

// Guards I21.
func TestSpawnMonitorSeesInstantExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		w, ch := watcher(t, a)
		// The child is gone before SpawnMonitor even returns, and still the
		// Down carries its real reason, never noproc.
		for range 20 {
			child, ref, err := w.SpawnMonitor[*testpb.Ping](func(*proc.Process[*testpb.Ping]) error {
				return errors.New("boom")
			})
			if err != nil {
				t.Fatal(err)
			}
			m := recv(t, ch)
			if m.Down == nil || m.Down.Ref != ref || m.Down.PID != child.PID() || m.Down.Reason != "boom" {
				t.Fatalf("got %+v", m.Down)
			}
		}
		if info, _ := a.Process(w.PID()); info.Monitors != 0 {
			t.Fatalf("monitors left: %d", info.Monitors)
		}
	})
}

func TestSpawnRecordsParent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		w, _ := watcher(t, a)
		orphan, err1 := a.Spawn(echo)
		child, err2 := w.Spawn(echo)
		watched, _, err3 := w.SpawnMonitor(echo)
		if err := errors.Join(err1, err2, err3); err != nil {
			t.Fatal(err)
		}
		// Only SpawnMonitor monitors: one watcher, on one child.
		for _, tc := range []struct {
			addr     proc.Addr[*testpb.Ping]
			parent   proc.PID
			watchers int
		}{{orphan, proc.PID{}, 0}, {child, w.PID(), 0}, {watched, w.PID(), 1}} {
			info, ok := a.Process(tc.addr.PID())
			if !ok || info.Parent != tc.parent || info.Watchers != tc.watchers {
				t.Errorf("%v: %+v, want parent %v and %d watchers", tc.addr, info, tc.parent, tc.watchers)
			}
		}
		if info, _ := a.Process(w.PID()); info.Monitors != 1 {
			t.Fatalf("monitors: %d", info.Monitors)
		}
	})
}

func TestSpawnMonitorFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		w, downs := watcher(t, a)
		_, _ = a.Spawn(echo, proc.WithName("taken"))
		if _, _, err := w.SpawnMonitor[*testpb.Ping](echo, proc.WithName("taken")); !errors.Is(err, proc.ErrNameTaken) {
			t.Fatalf("got %v", err)
		}
		if info, _ := a.Process(w.PID()); info.Monitors != 0 {
			t.Fatalf("a failed spawn left a monitor: %d", info.Monitors)
		}
		// A process that has exited spawns nothing.
		gone := make(chan *proc.Process[proto.Message], 1)
		_, _, _ = w.SpawnMonitor[proto.Message](func(p *proc.Process[proto.Message]) error { gone <- p; return nil })
		dead := <-gone
		if m := recv(t, downs); m.Down == nil {
			t.Fatalf("got %+v", m)
		}
		spawned := a.Info().Spawned
		if _, _, err := dead.SpawnMonitor[*testpb.Ping](echo); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("got %v", err)
		}
		if _, err := dead.Spawn[*testpb.Ping](echo); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("got %v", err)
		}
		if n := a.Info().Spawned; n != spawned {
			t.Fatalf("spawned %d, then %d", spawned, n)
		}
		c.Stop("a")
		if _, _, err := w.SpawnMonitor[*testpb.Ping](echo); err == nil {
			t.Fatal("spawn on a stopped node")
		}
	})
}

// A parent that exits while SpawnMonitor runs on another goroutine leaves
// no child watching it: each spawn either fails or is demonitored.
func TestSpawnMonitorRacesParentExit(t *testing.T) {
	// On real time, not in a synctest bubble: its contenders never wait,
	// so a bubble's clock would never move for the polls below.
	func() {
		c := proctest.New(t, "a")
		a := c.Node("a")
		w, downs := watcher(t, a)
		// Contend Node.mu so a spawn stalls between its steps. Each contender
		// yields between lookups: four that spin on one CPU starve every other
		// goroutine for a time slice each, and the test took minutes to hours.
		stop := make(chan struct{})
		defer close(stop)
		for range 4 {
			go func() {
				for {
					select {
					case <-stop:
						return
					default:
						a.Whereis("x")
						runtime.Gosched()
					}
				}
			}()
		}
		for i := range 2000 {
			ready := make(chan *proc.Process[proto.Message], 1)
			pa, _ := a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
				ready <- p
				_, err := p.Receive()
				return err
			})
			p := <-ready
			w.Monitor(pa)
			kids := make(chan []proc.PID, 1)
			// Spawns until the parent's exit refuses one, yielding after each so
			// that the exit lands among them even on one CPU, and 64 at most: a
			// spawner that ran a whole time slice made thousands a round, each
			// to be polled and killed, until the race detector ran out of memory.
			go func() {
				var ps []proc.PID
				for len(ps) < 64 {
					k, _, err := p.SpawnMonitor[*testpb.Ping](echo)
					if err != nil {
						break
					}
					ps = append(ps, k.PID())
					runtime.Gosched()
				}
				kids <- ps
			}()
			_ = a.Exit(t.Context(), pa, "killed")
			ps := <-kids
			recv(t, downs)
			deadline := time.Now().Add(2 * time.Second)
			for _, k := range ps {
				for {
					info, _ := a.Process(k)
					if info.Watchers == 0 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("iteration %d: child %v of %d still watched by its dead parent", i, k, len(ps))
					}
					time.Sleep(time.Millisecond)
				}
				_ = a.Exit(t.Context(), k, "killed")
			}
		}
	}()
}

// A process that has exited places no watch, and so dials no peer for one.
func TestAnExitedProcessDialsNoPeerToWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		target := spawnEcho(t, c.Node("b"))
		ready := make(chan *proc.Process[*testpb.Ping], 1)
		if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			ready <- p
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		p := <-ready
		synctest.Wait() // it has exited
		p.Monitor(target)
		p.Link(target)
		if peers := peersOf(a); len(peers) != 0 {
			t.Fatalf("a dialed %v", peers)
		}
	})
}
