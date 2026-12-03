package proc_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// tapHooks records what OnReceive and OnExit are told, and how often each
// message's Done runs.
type tapHooks struct {
	proc.NopHooks
	mu       sync.Mutex
	receives []proc.ReceiveInfo
	dones    map[proc.PID]int
	exits    map[proc.PID]tapExit
}

type tapExit struct {
	info   proc.ProcessInfo
	reason string
}

func newTapHooks() *tapHooks {
	return &tapHooks{dones: map[proc.PID]int{}, exits: map[proc.PID]tapExit{}}
}

func (h *tapHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.receives = append(h.receives, r)
	return md, func(error) {
		h.mu.Lock()
		h.dones[r.PID]++
		h.mu.Unlock()
	}
}

func (h *tapHooks) OnExit(info proc.ProcessInfo, reason string) {
	h.mu.Lock()
	h.exits[info.PID] = tapExit{info, reason}
	h.mu.Unlock()
}

// receivesOf is what OnReceive was told for pid.
func (h *tapHooks) receivesOf(pid proc.PID) []proc.ReceiveInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []proc.ReceiveInfo
	for _, r := range h.receives {
		if r.PID == pid {
			out = append(out, r)
		}
	}
	return out
}

// exitOf waits for to's exit on n, which must not have come yet, and
// returns where its reason comes.
func exitOf(t *testing.T, n *proc.Node, to proc.Target) <-chan string {
	t.Helper()
	ch := make(chan string, 1)
	go func() {
		reason, err := n.Wait(context.Background(), to)
		if err != nil {
			reason = err.Error()
		}
		ch <- reason
	}()
	synctest.Wait()
	return ch
}

// isExit reports whether err is the exit asked with reason.
func isExit(err error, reason string) bool {
	ee, ok := errors.AsType[*proc.ExitError](err)
	return ok && ee.Reason == reason
}

// ReceiveTimeout, as Receive, hands over a message queued before the
// process was told to exit, with no error; the next one reports the exit.
func TestReceiveTimeoutTakesAMessageQueuedBeforeAnExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		gate, got := make(chan struct{}), make(chan error, 2)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-gate
			m, err := p.ReceiveTimeout(time.Minute)
			if err == nil && m.Body.GetN() != 7 {
				err = fmt.Errorf("got %v", m.Body)
			}
			got <- err
			_, err = p.ReceiveTimeout(time.Minute)
			got <- err
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := addr.Send(t.Context(), a, &testpb.Ping{N: 7}); err != nil {
			t.Fatal(err)
		}
		if err := a.Exit(t.Context(), addr, "bye"); err != nil {
			t.Fatal(err)
		}
		close(gate)
		if err := <-got; err != nil {
			t.Fatalf("the queued message: %v", err)
		}
		if err := <-got; !isExit(err, "bye") {
			t.Fatalf("after it: %v", err)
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

// A call made with CallTo asks for no watch: Msg.Watch does nothing for it,
// where for a CallMonitor's it refuses a process that does not exist with
// ErrNoProc.
func TestCallToAsksForNoWatch(t *testing.T) {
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
		if _, err := w.CallTo[*testpb.Pong](t.Context(), h.PID(), &testpb.Ping{}); err != nil {
			t.Fatalf("CallTo: %v", err)
		}
		_, _, err = h.CallMonitor[*testpb.Pong](t.Context(), w, &testpb.Ping{})
		if _, ok := errors.AsType[*proc.RemoteError](err); !ok || !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("CallMonitor: %v, want the handler's ErrNoProc", err)
		}
	})
}

// A process named x that links to x on another node links to that
// process: only x on its own node is itself.
func TestLinkToItsNameOnAnotherNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		other := spawnEcho(t, c.Node("b"), proc.WithName("x"))
		linked, got := make(chan struct{}), make(chan proc.Msg[proto.Message], 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(proc.Name{Node: "b", Name: "x"})
			close(linked)
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m
			return nil
		}, proc.WithName("x")); err != nil {
			t.Fatal(err)
		}
		<-linked
		if err := other.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil { // b's x exits
			t.Fatal(err)
		}
		if m := recv(t, got); m.Exited == nil || m.Exited.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", m)
		}
	})
}

// Unlink takes the link to its target and leaves the others.
func TestUnlinkTakesOnlyItsTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		x, y := spawnEcho(t, a), spawnEcho(t, a)
		ready, got := make(chan struct{}), make(chan proc.Msg[proto.Message], 4)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(x)
			p.Link(y)
			p.Unlink(x)
			close(ready)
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
		<-ready
		for _, to := range []proc.Addr[*testpb.Ping]{x, y} {
			if err := to.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		if m := recv(t, got); m.Exited == nil || m.Exited.PID != y.PID() {
			t.Fatalf("%+v", m)
		}
	})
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
		if peers := a.Peers(); len(peers) != 0 {
			t.Fatalf("a dialed %v", peers)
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

// A process that runs and has not called Receive yet is running.
func TestAProcessRunsBeforeItReceives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		release := make(chan struct{})
		defer close(release)
		addr, err := a.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil })
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if info, _ := a.Process(addr.PID()); info.State != proc.StateRunning {
			t.Fatalf("state %v", info.State)
		}
	})
}

// panicRecords keeps the error records logged.
type panicRecords struct {
	mu  sync.Mutex
	got []slog.Record
}

func (h *panicRecords) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelError }
func (h *panicRecords) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.got = append(h.got, r.Clone())
	h.mu.Unlock()
	return nil
}
func (h *panicRecords) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *panicRecords) WithGroup(string) slog.Handler      { return h }

// A panic in a process is logged, with its value and its stack.
func TestAPanicIsLoggedWithItsStack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &panicRecords{}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(h))}, "a").Node("a")
		e := spawnEcho(t, a)
		reason := exitOf(t, a, e)
		if err := e.Send(t.Context(), a, &testpb.Ping{N: -200}); err != nil {
			t.Fatal(err)
		}
		if r := <-reason; r != "panic: kaboom" {
			t.Fatalf("reason %q", r)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, r := range h.got {
			attrs := map[string]string{}
			r.Attrs(func(a slog.Attr) bool {
				attrs[a.Key] = a.Value.String()
				return true
			})
			if attrs["panic"] == "kaboom" && strings.Contains(attrs["stack"], "proc_test.echo") {
				return
			}
		}
		t.Fatalf("no record of the panic among %d", len(h.got))
	})
}

// An unnamed process's goroutine carries no name label; a named one's does.
func TestOnlyANamedProcessHasANameLabel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		for name, opts := range map[string][]proc.SpawnOption{"": nil, "x": {proc.WithName("x")}} {
			label := make(chan string, 1)
			if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				v, ok := pprof.Label(p.Context(), proc.ProfileName)
				if !ok {
					v = "none"
				}
				label <- v
				return nil
			}, opts...); err != nil {
				t.Fatal(err)
			}
			if got, want := <-label, cmp.Or(name, "none"); got != want {
				t.Fatalf("name label %q, want %q", got, want)
			}
		}
	})
}

// A process asked to exit ends with the reason asked, whatever its function
// returns.
func TestAnExitsReasonIsTheOneAsked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, _ = p.Receive()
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

// context.Canceled ends a process with reason shutdown only when its node
// stops: before, it is that error's text, and during a stop another error
// is its own text. OnExit sees each process exiting.
func TestShutdownIsForAStoppingNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h)}, "a")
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

// OnReceive sees whether what the process takes is a call, and how long it
// waited in the mailbox: a Down, which nobody queued, waited for nothing.
func TestOnReceiveSeesTheCallAndTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h)}, "a").Node("a")
		target := spawnEcho(t, a)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			p.Monitor(target)
			time.Sleep(time.Second)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.IsCall() {
					_ = m.Reply(&testpb.Pong{}, nil)
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait() // it took the message, and waits
		if _, err := addr.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if err := target.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		got := h.receivesOf(addr.PID())
		if len(got) != 3 {
			t.Fatalf("%d receives", len(got))
		}
		for i, want := range []struct {
			call, down bool
			waited     time.Duration
		}{{false, false, time.Second}, {true, false, 0}, {false, true, 0}} {
			if r := got[i]; r.Call != want.call || (r.Down != nil) != want.down || r.Waited != want.waited {
				t.Errorf("receive %d: call %v, down %v, waited %v", i, r.Call, r.Down != nil, r.Waited)
			}
		}
	})
}

// OnReceive's Done runs once for each message: when the process next calls
// Receive, here one that times out, or exits.
func TestOnReceiveDoneRunsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h)}, "a").Node("a")
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			_, _ = p.ReceiveTimeout(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		reason := exitOf(t, a, addr)
		if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		<-reason
		h.mu.Lock()
		defer h.mu.Unlock()
		if n := h.dones[addr.PID()]; n != 1 {
			t.Fatalf("Done ran %d times", n)
		}
	})
}

// LastMessage names the type of the last message the process took.
func TestLastMessageIsTheLastTaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		col, ch := collector(t, a)
		for _, m := range []proto.Message{&testpb.Ping{}, &testpb.Pong{}} {
			if err := col.Send(t.Context(), a, m); err != nil {
				t.Fatal(err)
			}
			recv(t, ch)
		}
		info, _ := a.Process(col.PID())
		if want := string((&testpb.Pong{}).ProtoReflect().Descriptor().FullName()); info.LastMessage != want {
			t.Fatalf("last message %q, want %q", info.LastMessage, want)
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

// A mailbox limit of one holds one message: the next is a dead letter, and
// a call fails.
func TestAMailboxLimitOfOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &countingHooks{}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h)}, "a").Node("a")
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
