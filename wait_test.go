package proc_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// Wait returns a process's exit reason to plain Go: by PID, by name, and
// for a node that stops; a process that has exited is ErrNoProc, and a
// peer's an error.
// Guards I26.
func TestWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		e, _ := a.Spawn(echo, proc.WithName("echo"))
		type result struct {
			reason string
			err    error
		}
		wait := func(to proc.Target) <-chan result {
			ch := make(chan result, 1)
			go func() {
				reason, err := a.Wait(t.Context(), to)
				ch <- result{reason, err}
			}()
			return ch
		}
		byName, byPID := wait(proc.Name{Node: "a", Name: "echo"}), wait(e.PID())
		synctest.Wait()
		if err := a.Exit(t.Context(), e.PID(), "boom"); err != nil {
			t.Fatal(err)
		}
		for _, ch := range []<-chan result{byName, byPID} {
			if r := <-ch; r.reason != "boom" || r.err != nil {
				t.Fatalf("%+v", r)
			}
		}
		if _, err := a.Wait(t.Context(), e.PID()); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("exited: %v", err)
		}
		if _, err := a.Wait(t.Context(), proc.Global{Name: "nobody"}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a global name nobody holds: %v", err)
		}
		remote, _ := c.Node("b").Spawn(echo)
		if _, err := a.Wait(t.Context(), remote.PID()); err == nil || errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a peer's process: %v", err)
		}

		// A wait given up leaves the process alone; one still on when the
		// node stops ends with the shutdown.
		e2, _ := a.Spawn(echo)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := a.Wait(ctx, e2.PID()); !errors.Is(err, context.Canceled) {
			t.Fatalf("given up: %v", err)
		}
		if _, ok := a.Process(e2.PID()); !ok {
			t.Fatal("the process is gone")
		}
		stopped := wait(e2.PID())
		synctest.Wait()
		c.Stop("a")
		if r := <-stopped; r.reason != proc.ReasonShutdown || r.err != nil {
			t.Fatalf("%+v", r)
		}
	})
}

// Wait finds a process of this node by its global name, and a target with no
// node is no process of this one.
func TestWaitForAGlobalName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := &globals{}
		n := lone(t, proc.Config{Names: names})
		e := spawnEcho(t, n)
		names.set("svc", e.PID())
		reason := make(chan string, 1)
		go func() {
			r, err := n.Wait(t.Context(), proc.Global{Name: "svc"})
			if err != nil {
				r = err.Error()
			}
			reason <- r
		}()
		synctest.Wait()
		if err := n.Exit(t.Context(), e.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		if r := <-reason; r != "done" {
			t.Fatalf("got %q", r)
		}
		if _, err := n.Wait(t.Context(), proc.PID{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("no node: %v", err)
		}
	})
}

// A process found exited has left the registry, its name free, however it
// is found: by Wait, or by a monitor's Down, noproc for one placed as it
// exits. The race is between goroutines, so the test repeats it.
// Guards I34.
func TestAProcessFoundExitedHasLeftTheRegistry(t *testing.T) {
	n := proctest.New(t, "a").Node("a")
	quick := func(*proc.Process[*testpb.Ping]) error { return nil }
	gone := func(i int, pid proc.PID) error {
		if _, ok := n.Process(pid); ok {
			return fmt.Errorf("spawn %d: registered once found exited", i)
		}
		return nil
	}
	for i := range 10000 {
		a, err := n.Spawn(quick, proc.WithName("x"))
		if err != nil {
			t.Fatalf("spawn %d: %v", i, err)
		}
		if _, err := n.Wait(t.Context(), a.PID()); err != nil && !errors.Is(err, proc.ErrNoProc) {
			t.Fatal(err)
		}
		if err := gone(i, a.PID()); err != nil {
			t.Fatal("Wait:", err)
		}
	}
	errc := make(chan error, 1)
	_, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		errc <- func() error {
			for i := range 10000 {
				a, err := n.Spawn(quick, proc.WithName("x"))
				if err != nil {
					return fmt.Errorf("spawn %d: %w", i, err)
				}
				ref := p.Monitor(a.PID())
				if m, err := p.Receive(); err != nil || m.Down == nil || m.Down.Ref != ref {
					return fmt.Errorf("spawn %d: %+v, %v", i, m, err)
				}
				if err := gone(i, a.PID()); err != nil {
					return err
				}
			}
			return nil
		}()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal("Monitor:", err)
	}
}
