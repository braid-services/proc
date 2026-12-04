package proc_test

import (
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// globals is a Config.Names whose names a test sets.
type globals struct {
	mu   sync.Mutex
	held map[string]proc.PID
}

func (g *globals) Lookup(name string) (proc.PID, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	pid, ok := g.held[name]
	return pid, ok
}

// set makes pid the holder of name.
func (g *globals) set(name string, pid proc.PID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held == nil {
		g.held = map[string]proc.PID{}
	}
	g.held[name] = pid
}

// withGlobals gives every node of a cluster g for its Config.Names.
func withGlobals(g *globals) []proctest.Option {
	return []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Names = g })}
}

// A Global reaches whichever process holds the name, wherever it runs, for
// every kind of request; one no one holds is a process that does not exist.
func TestGlobal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &globals{}
		c := proctest.NewWith(t, withGlobals(g), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ledger := spawnEcho(t, b)
		g.set("ledger", ledger.PID())
		addr := proc.AddrOf[*testpb.Ping](proc.Global{Name: "ledger"})
		if addr.String() != "{ledger@global}" || addr.Name() != "ledger" || (proc.Global{Name: "x"}).String() != "{x@global}" {
			t.Fatalf("%v %q", addr, addr.Name())
		}
		if r, err := addr.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil || r.N != 2 {
			t.Fatalf("call: %v %v", r, err)
		}
		dead := a.Info().DeadLetters
		if err := proc.AddrOf[*testpb.Ping](proc.Global{Name: "nobody"}).Send(ctx(t), a, &testpb.Ping{}); err != nil {
			t.Fatal(err) // no one holds it: a dead letter
		}
		if a.Info().DeadLetters != dead+1 {
			t.Fatal("no dead letter")
		}

		// Monitors and links of a Global follow the process they found, and
		// their Down names the global.
		w, downs := watcher(t, a)
		w.Monitor(proc.Global{Name: "ledger"})
		ref := w.Monitor(proc.Global{Name: "nobody"})
		if m := recv(t, downs); m.Down == nil || m.Down.Ref != ref || m.Down.Name != "nobody" || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("down of nobody: %+v", m.Down)
		}
		w.SetTrapExit(true)
		w.Link(proc.Global{Name: "ledger"})
		w.Unlink(proc.Global{Name: "ledger"})
		w.Link(proc.Global{Name: "ledger"})
		waitWatchers(t, b, ledger.PID(), 2)
		// echo places no watch for a CallMonitor: its monitor is Down at once.
		r, ref2, err := addr.CallMonitor[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1})
		if err != nil || r.N != 2 {
			t.Fatalf("call monitor: %v %v", r, err)
		}
		if m := recv(t, downs); m.Down == nil || m.Down.Ref != ref2 || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("call monitor's down: %+v", m.Down)
		}
		if err := a.Exit(ctx(t), proc.Global{Name: "ledger"}, "done"); err != nil {
			t.Fatal(err)
		}
		var down, exited int
		for range 2 { // the monitor's Down, the link's Exited
			switch m := recv(t, downs); {
			case m.Exited != nil && m.Exited.Reason == "done" && m.Exited.Name == "ledger":
				exited++
			case m.Down != nil && m.Down.Reason == "done" && m.Down.PID == ledger.PID() && m.Down.Name == "ledger":
				down++
			default:
				t.Fatalf("after exit: %+v %+v", m.Down, m.Exited)
			}
		}
		if down != 1 || exited != 1 {
			t.Fatalf("down %d, exited %d", down, exited)
		}

		// A name that leads to a process that has exited leads nowhere.
		if _, err := addr.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("call after exit: %v", err)
		}
	})
}

// A monitor or a link placed by a global name names it in the Down or the
// Exited its node's loss brings, as in those its holder's exit brings.
// Guards I31.
func TestGlobalWatchesNameTheGlobalOnNoConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &globals{}
		c := proctest.NewWith(t, withGlobals(g), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ledger := spawnEcho(t, b)
		g.set("ledger", ledger.PID())
		w, msgs := watcher(t, a)
		w.SetTrapExit(true)
		w.Monitor(proc.Global{Name: "ledger"})
		w.Link(proc.Global{Name: "ledger"})
		waitWatchers(t, b, ledger.PID(), 2)
		c.Partition("a", "b")
		for range 2 { // the monitor's Down, the link's Exited
			switch m := recv(t, msgs); {
			case m.Down != nil && m.Down.Reason == proc.ReasonNoConnection && m.Down.Name == "ledger":
			case m.Exited != nil && m.Exited.Reason == proc.ReasonNoConnection && m.Exited.Name == "ledger":
			default:
				t.Fatalf("after the partition: %+v %+v", m.Down, m.Exited)
			}
		}
	})
}

// Unlinking a global name takes back the link it placed after the name has
// moved to another process: the one it led to no longer ends the linker.
func TestUnlinkAGlobalThatMoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := &globals{}
		c := proctest.NewWith(t, withGlobals(g), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		first := spawnEcho(t, b)
		g.set("ledger", first.PID())
		w, msgs := watcher(t, a)
		w.SetTrapExit(true)
		w.Link(proc.Global{Name: "ledger"})
		waitWatchers(t, b, first.PID(), 1)
		g.set("ledger", spawnEcho(t, b).PID())
		w.Unlink(proc.Global{Name: "ledger"})
		waitWatchers(t, b, first.PID(), 0)
		if err := a.Exit(ctx(t), first.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		noMore(t, msgs)
	})
}

// Without Config.Names, a Global is a process that does not exist.
func TestNoNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		if _, err := proc.AddrOf[*testpb.Ping](proc.Global{Name: "ledger"}).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("call: %v", err)
		}
	})
}
