package proc_test

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// The requested exit reason wins even when the process never returns.
func TestAnExitsReasonIsTheOneAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, _ = p.Receive()
			runtime.Goexit()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		reason := exitOf(t, a, addr)
		if err := a.Exit(t.Context(), addr, "bye"); err != nil {
			t.Fatal(err)
		}
		if r := <-reason; r != "bye" {
			t.Fatalf("reason %q", r)
		}
	})
}

// A process told to exit ends with the reason it was told, whatever its
// function returns then.
func TestExitReasonOutlastsWhatTheProcessReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		n := lone(t, proc.Config{Logger: slog.New(logs)})
		w, downs := watcher(t, n)
		for _, ret := range []error{nil, errors.New("own"), panickingError{}} {
			addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				_, _ = p.Receive()
				return ret
			})
			if err != nil {
				t.Fatal(err)
			}
			ref := w.Monitor(addr)
			if err := n.Exit(ctx(t), addr, "told"); err != nil {
				t.Fatal(err)
			}
			if m := recv(t, downs); m.Down == nil || m.Down.Ref != ref || m.Down.Reason != "told" {
				t.Fatalf("returning %T: %+v", ret, m.Down)
			}
		}
		for _, attrs := range logs.attrs() {
			if attrs["panic"] == "bad error" {
				t.Fatal("formatted the returned error after an exit was requested")
			}
		}
	})
}

// context.Canceled ends a process with reason shutdown only when its node
// stops: before, it is that error's text, and during a stop another error
// is its own text. OnExit sees each process exiting.
func TestShutdownIsForAStoppingNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a")
		a := c.Node("a")
		canceled, err := a.Spawn(func(*proc.Process[*testpb.Ping]) error { return context.Canceled })
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		flushed, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return errors.New("flushed")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		stopped := spawnEcho(t, a)
		c.Stop("a")
		h.mu.Lock()
		defer h.mu.Unlock()
		for pid, want := range map[proc.PID]string{
			canceled.PID(): context.Canceled.Error(),
			flushed.PID():  "flushed",
			stopped.PID():  proc.ReasonShutdown,
		} {
			if e := h.exits[pid]; e.reason != want || e.info.State != proc.StateExiting {
				t.Errorf("%v: reason %q, state %v; want %q", pid, e.reason, e.info.State, want)
			}
		}
	})
}

type panickingError struct{}

func (panickingError) Error() string { panic("bad error") }

// Reading the returned error is part of the process, even for a typed nil.
func TestAnExitReasonCannotPanicTheNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits := make(chan string, 1)
		n := lone(t, proc.Config{
			Logger: slog.New(slog.DiscardHandler),
			Hooks:  []proc.Hooks{{OnExit: func(_ proc.Info, reason string) { exits <- reason }}},
		})
		for _, tc := range []struct {
			err  error
			want string
		}{
			{(*proc.ExitError)(nil), "proc: nil *ExitError"},
			{panickingError{}, "panic: bad error"},
		} {
			if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { return tc.err }); err != nil {
				t.Fatal(err)
			}
			if got := within(t, exits, "the exit"); got != tc.want {
				t.Errorf("returned %T: exit %q, want %q", tc.err, got, tc.want)
			}
		}
	})
}

// A panic in a process is logged, with its value and its stack.
func TestAPanicIsLoggedWithItsStack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(logs))}, "a").Node("a")
		e := spawnEcho(t, a)
		reason := exitOf(t, a, e)
		if err := e.Send(t.Context(), a, &testpb.Ping{N: -200}); err != nil {
			t.Fatal(err)
		}
		if r := <-reason; r != "panic: kaboom" {
			t.Fatalf("reason %q", r)
		}
		records := logs.attrs()
		for _, attrs := range records {
			if attrs["panic"] == "kaboom" && strings.Contains(attrs["stack"], "proc_test.echo") {
				return
			}
		}
		t.Fatalf("no record of the panic among %d", len(records))
	})
}

// A process's Context ends once it has exited, however it exits.
func TestAProcessContextEndsWhenItExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		ctxs := make(chan context.Context, 1)
		if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			ctxs <- p.Context()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		within(t, (<-ctxs).Done(), "the end of its context")
	})
}

// The node counts the processes that exited.
func TestNodeCountsExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		before := a.Info().Exited
		for range 3 {
			if err := spawnEcho(t, a).Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if got := a.Info().Exited - before; got != 3 {
			t.Fatalf("%d exits counted", got)
		}
	})
}
