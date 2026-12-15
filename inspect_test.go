package proc_test

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Inspect's map is a copy, made on the process's goroutine: the process may
// go on changing the map its inspect function returned, here as soon as
// Receive returns, right after it served the Inspect, before a copy made on
// the caller's side would be.
// Guards I41.
func TestInspectReturnsACopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		state := map[string]string{"n": "0"}
		hold := make(chan struct{})
		w, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Body.GetN() == 0 {
					<-hold
					continue
				}
				state["n"] = strconv.Itoa(int(m.Body.GetN()))
			}
		}, proc.WithInspect(func() map[string]string { return state }))
		if err != nil {
			t.Fatal(err)
		}
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 0}) // busy until hold closes
		synctest.Wait()
		got := make(chan map[string]string, 1)
		go func() {
			m, err := a.Inspect(t.Context(), w.PID())
			if err != nil {
				t.Error(err)
			}
			got <- m
		}()
		synctest.Wait()                                // the Inspect waits for the process
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 1}) // next after it
		close(hold)
		m := <-got
		synctest.Wait()
		if m["n"] != "0" || state["n"] != "1" {
			t.Fatalf("the caller's map %v, the process's %v", m, state)
		}
	})
}

func TestInspectAndInfo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		type state struct{ handled int }
		s := &state{}
		release := make(chan struct{})
		e, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				s.handled++
				if m.Body.N == 7 {
					<-release // simulate a long handler
				}
			}
		}, proc.WithName("insp"), proc.WithLabel("order"), proc.WithInspect(func() map[string]string {
			return map[string]string{"handled": strconv.Itoa(s.handled)}
		}))
		for range 3 {
			_ = e.Send(t.Context(), a, &testpb.Ping{N: 1})
		}
		time.Sleep(20 * time.Millisecond)
		got, err := a.Inspect(ctx(t), e.PID())
		if err != nil || got["handled"] != "3" {
			t.Fatalf("inspect: %v %v", got, err)
		}
		info, _ := a.Process(e.PID())
		if info.Label != "order" || info.Name != "insp" || info.Received != 3 || info.State != proc.StateIdle ||
			info.LastMessage != "braid.proc.test.v1.Ping" || info.Type != "*testpb.Ping" {
			t.Fatalf("info %+v", info)
		}
		// Busy process: inspect times out with a reason, and the mailbox shows the backlog.
		_ = e.Send(t.Context(), a, &testpb.Ping{N: 7})
		_ = e.Send(t.Context(), a, &testpb.Ping{N: 1})
		time.Sleep(20 * time.Millisecond)
		short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if _, err := a.Inspect(short, e.PID()); err == nil || !strings.Contains(err.Error(), "busy") {
			t.Fatalf("want busy error, got %v", err)
		}
		info, _ = a.Process(e.PID())
		if info.State != proc.StateRunning || info.Mailbox.Depth != 1 || info.Mailbox.OldestAge <= 0 {
			t.Fatalf("busy info %+v", info)
		}
		close(release)
		ni := a.Info()
		if ni.ID.Name != "a" || ni.Processes != 1 || ni.Spawned != 1 {
			t.Fatalf("node info %+v", ni)
		}
		if all := a.Processes(); len(all) != 1 || all[0].PID != e.PID() {
			t.Fatalf("processes %+v", all)
		}
	})
}

// A node's counts add up: a process that exited counts as exited, and no
// longer as running.
func TestNodeInfoCountsAnExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		spawnEcho(t, a)
		gone, err := a.Spawn(func(*proc.Process[*testpb.Ping]) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Wait(t.Context(), gone.PID()); err != nil && !errors.Is(err, proc.ErrNoProc) {
			t.Fatal(err)
		}
		if ni := a.Info(); ni.Processes != 1 || ni.Spawned != 2 || ni.Exited != 1 {
			t.Fatalf("%d running, %d spawned, %d exited; want 1, 2, 1", ni.Processes, ni.Spawned, ni.Exited)
		}
	})
}

func TestInspectWhileBacklogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		release := make(chan struct{})
		entered := make(chan struct{}, 1)
		handled := 0
		e, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				handled++
				if m.Body.N == 7 {
					entered <- struct{}{}
					<-release
				}
			}
		}, proc.WithInspect(func() map[string]string { return map[string]string{"n": "x"} }))
		_ = e.Send(t.Context(), a, &testpb.Ping{N: 7})
		<-entered
		_ = e.Send(t.Context(), a, &testpb.Ping{N: 1}) // queued behind the busy handler
		got := make(chan error, 1)
		go func() { _, err := a.Inspect(ctx(t), e.PID()); got <- err }()
		time.Sleep(20 * time.Millisecond)
		close(release) // the pending inspect is served before the queued message
		if err := <-got; err != nil {
			t.Fatal(err)
		}
		// The inspect function itself blocking: the caller's ctx bounds the wait.
		blockInspect := make(chan struct{})
		e2, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.Receive()
			return err
		}, proc.WithInspect(func() map[string]string { <-blockInspect; return nil }))
		short, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		if _, err := a.Inspect(short, e2.PID()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		close(blockInspect)
	})
}

func TestBusyMeasuresTheCurrentMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		release := make(chan struct{})
		defer close(release)
		p, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Body.GetN() == 1 {
					<-release
				}
			}
		})
		time.Sleep(300 * time.Millisecond) // old, but idle
		_ = p.Send(t.Context(), a, &testpb.Ping{N: 1})
		time.Sleep(20 * time.Millisecond)
		short, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		_, err := a.Inspect(short, p.PID())
		if d := busyFor(t, err); d > 200*time.Millisecond {
			t.Fatalf("busy must count from the message, not the start: %v", err)
		}
		// A process that never took a message counts from its start.
		stuck, _ := a.Spawn[*testpb.Ping](func(*proc.Process[*testpb.Ping]) error { <-release; return nil })
		time.Sleep(50 * time.Millisecond)
		short2, cancel2 := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel2()
		_, err = a.Inspect(short2, stuck.PID())
		if d := busyFor(t, err); d < 50*time.Millisecond {
			t.Fatalf("busy since start: %v", err)
		}
		// Untyped processes are named proto.Message, not by the alias's target.
		u, _ := a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error { _, err := p.Receive(); return err })
		if info, _ := a.Process(u.PID()); info.Type != "proto.Message" || info.Label != "proto.Message" {
			t.Fatalf("%+v", info)
		}
	})
}

// BusyFor counts from a batch taken, also when the batch begins with a Down
// that Demonitor took back, which Receive passes over.
func TestBusyForCountsFromABatchBegunByADownTakenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		queued := make(chan struct{})
		w, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			p.Demonitor(p.Monitor(proc.Name{Node: "a", Name: "nobody"})) // its Down queued, then taken back
			close(queued)
			time.Sleep(2 * time.Second)
			if _, err := p.Receive(); err != nil {
				return err
			}
			time.Sleep(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-queued
		if err := w.Send(t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2*time.Second + 500*time.Millisecond)
		if info, _ := a.Process(w.PID()); info.BusyFor != 500*time.Millisecond {
			t.Fatalf("busy for %v, want 500ms: since the batch it took", info.BusyFor)
		}
	})
}

// BusyFor counts from a batch taken when Downs that Demonitor took back end
// the batch before it and begin this one, all of which Receive passes over.
func TestBusyForCountsFromABatchBetweenDownsTakenBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		sent, taken := make(chan struct{}), make(chan struct{})
		w, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-sent
			ending := p.Monitor(proc.Name{Node: "a", Name: "nobody"}) // its Down queued behind the Ping
			if _, err := p.Receive(); err != nil {                    // a batch of the Ping and that Down
				return err
			}
			p.Demonitor(ending)
			p.Demonitor(p.Monitor(proc.Name{Node: "a", Name: "nobody"})) // its Down begins the next batch
			taken <- struct{}{}
			<-sent
			time.Sleep(2 * time.Second)
			if _, err := p.Receive(); err != nil {
				return err
			}
			time.Sleep(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		send := func() {
			if err := w.Send(t.Context(), a, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			sent <- struct{}{}
		}
		send()
		<-taken
		send()
		time.Sleep(2*time.Second + 500*time.Millisecond)
		if info, _ := a.Process(w.PID()); info.BusyFor != 500*time.Millisecond {
			t.Fatalf("busy for %v, want 500ms: since the batch it took", info.BusyFor)
		}
	})
}

// Busy counts the time a process spends anywhere but waiting in Receive,
// waits in Call included, and BusyFor the time since it took the messages
// queued for it at once.
func TestBusyTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		a := proctest.NewWith(t, []proctest.Option{hooksOn("a", r.hooks())}, "a").Node("a")
		events := r.listen()
		slow, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				time.Sleep(3 * time.Second)
				_ = m.Reply(&testpb.Pong{}, nil)
			}
		})
		w, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			time.Sleep(2 * time.Second)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Body.N == 1 {
					if _, err := slow.Call[*testpb.Pong](p.Context(), p, &testpb.Ping{}); err != nil {
						return err
					}
				} else {
					time.Sleep(time.Second)
				}
			}
		})
		check := func(when string, busy, busyFor time.Duration) {
			t.Helper()
			info, _ := a.Process(w.PID())
			if info.Busy != busy || info.BusyFor != busyFor {
				t.Fatalf("%s: busy %v, for %v; want %v, for %v", when, info.Busy, info.BusyFor, busy, busyFor)
			}
		}
		time.Sleep(5 * time.Second)
		check("idle after its start", 2*time.Second, 0)
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 1})
		time.Sleep(time.Second)
		check("in a Call", 3*time.Second, time.Second)
		time.Sleep(4 * time.Second)
		check("idle after the Call", 5*time.Second, 0)
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 2})
		time.Sleep(500 * time.Millisecond)
		check("on one that ended a wait", 5500*time.Millisecond, 500*time.Millisecond)
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 2})
		_ = w.Send(t.Context(), a, &testpb.Ping{N: 2})
		time.Sleep(2 * time.Second)
		check("on the second of two queued while it was busy", 7500*time.Millisecond, 1500*time.Millisecond)
		time.Sleep(3 * time.Second)
		if err := a.Exit(t.Context(), w.PID(), "stop"); err != nil {
			t.Fatal(err)
		}
		ev := nextEvent(t, events, "exit")
		for ev.process.PID != w.PID() {
			ev = nextEvent(t, events, "exit")
		}
		if ev.process.Busy != 8*time.Second || ev.process.BusyFor != 0 {
			t.Fatalf("exited from a wait: busy %v, for %v", ev.process.Busy, ev.process.BusyFor)
		}
	})
}

// A wait ends the same whether a message, a timeout or an exit ends it: what
// the process does next is busy, and BusyFor counts from then.
func TestBusyTimeAfterAWaitEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		timer, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				if _, err := p.ReceiveTimeout(time.Second); !errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				time.Sleep(500 * time.Millisecond)
			}
		})
		teardown, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.Receive()
			time.Sleep(2 * time.Second)
			return err
		})
		// The timer works from 1s to 1.5s, 2.5s to 3s, and so on.
		time.Sleep(10*time.Second + 250*time.Millisecond)
		if info, _ := a.Process(timer.PID()); info.Busy != 3250*time.Millisecond || info.BusyFor != 250*time.Millisecond {
			t.Fatalf("timer: busy %v, for %v", info.Busy, info.BusyFor)
		}
		if err := a.Exit(t.Context(), teardown.PID(), "stop"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if info, _ := a.Process(teardown.PID()); info.Busy != time.Second || info.BusyFor != time.Second {
			t.Fatalf("teardown: busy %v, for %v", info.Busy, info.BusyFor)
		}
	})
}

// slowReceive takes a second over every message a process takes.
var slowReceive = proc.Hooks{OnReceive: func(_ proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	time.Sleep(time.Second)
	return md, nil
}}

// What OnReceive takes of a message that ended a wait is busy time.
func TestBusyTimeOfOnReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{slowReceive}, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		addr, _ := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		time.Sleep(time.Second)
		_ = addr.Send(t.Context(), n, &testpb.Ping{})
		time.Sleep(2 * time.Second)
		if info, _ := n.Process(addr.PID()); info.Busy != time.Second || info.BusyFor != 0 {
			t.Fatalf("busy %v, for %v", info.Busy, info.BusyFor)
		}
	})
}

// A Receive inside an inspect function, served while its process waits,
// leaves the wait as it found it.
func TestBusyTimeOfAReceiveInAnInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		var self *proc.Process[*testpb.Ping]
		addr, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			self = p
			time.Sleep(time.Second)
			_, err := p.Receive()
			return err
		}, proc.WithInspect(func() map[string]string {
			_, _ = self.ReceiveTimeout(time.Second)
			return nil
		}))
		time.Sleep(2 * time.Second)
		if _, err := a.Inspect(t.Context(), addr.PID()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if info, _ := a.Process(addr.PID()); info.Busy != time.Second || info.BusyFor != 0 {
			t.Fatalf("busy %v, for %v", info.Busy, info.BusyFor)
		}
	})
}

// An inspect function that panics in a wait ends the wait, for a process
// that recovers the panic and goes on as for one it ends.
func TestBusyTimeAfterAnInspectPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		panicked := false
		addr, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for p.Context().Err() == nil {
				func() {
					defer func() { _ = recover() }()
					if _, err := p.Receive(); err == nil {
						time.Sleep(time.Second)
					}
				}()
			}
			return nil
		}, proc.WithInspect(func() map[string]string {
			if !panicked {
				panicked = true
				panic("once")
			}
			return nil
		}))
		time.Sleep(time.Second)
		_, _ = a.Inspect(t.Context(), addr.PID())
		time.Sleep(time.Second)
		_ = addr.Send(t.Context(), a, &testpb.Ping{})
		time.Sleep(2 * time.Second)
		if info, _ := a.Process(addr.PID()); info.Busy != time.Second || info.BusyFor != 0 {
			t.Fatalf("busy %v, for %v", info.Busy, info.BusyFor)
		}
	})
}

// An inspect that cannot be delivered to a process waiting in Receive, as it
// serves another, says no busy time.
func TestInspectOfAProcessServingAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		p, _ := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.Receive()
			return err
		}, proc.WithInspect(func() map[string]string { time.Sleep(2 * time.Second); return nil }))
		synctest.Wait()
		go func() { _, _ = a.Inspect(t.Context(), p.PID()) }()
		synctest.Wait()
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := a.Inspect(short, p.PID()); err == nil || strings.Contains(err.Error(), "busy for") || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("inspect of a waiting process: %v", err)
		}
	})
}

func busyFor(t *testing.T, err error) time.Duration {
	t.Helper()
	if err == nil {
		t.Fatal("inspect of a busy process answered")
	}
	_, rest, ok := strings.Cut(err.Error(), "busy for ")
	d, perr := time.ParseDuration(strings.SplitN(rest, ":", 2)[0])
	if !ok || perr != nil {
		t.Fatalf("no duration in %v", err)
	}
	return d
}

// A process asked to exit, on its way out rather than in Receive, is
// ErrNoProc to Inspect at once: no wait for an answer it will not give.
func TestInspectOfAnExitingProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		exiting, release := make(chan struct{}), make(chan struct{})
		defer close(release) // even if the test fails: Stop waits for the process
		addr, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			<-p.Context().Done()
			close(exiting)
			<-release
			return nil
		}, proc.WithInspect(func() map[string]string { return nil }))
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Exit(t.Context(), addr, "stop"); err != nil {
			t.Fatal(err)
		}
		<-exiting
		if _, err := a.Inspect(ctx(t), addr.PID()); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("got %v", err)
		}
	})
}

// A stream of Inspects, each asked while the one before is served, leaves
// the process its messages: Receive serves those waiting as it starts, and
// takes a message before one asked since.
func TestInspectsLeaveTheProcessItsMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		var self proc.PID
		hold, handled := make(chan struct{}), make(chan int, 1)
		served := 0
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				switch m.Body.N {
				case 1:
					<-hold
				case 2:
					handled <- served
				}
			}
		}, proc.WithInspect(func() map[string]string {
			if served++; served < 100 {
				go func() { _, _ = a.Inspect(t.Context(), self) }()
				synctest.Wait() // the next is asked before this one is answered
			}
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		self = addr.PID()
		_ = addr.Send(t.Context(), a, &testpb.Ping{N: 1})
		synctest.Wait() // held
		go func() { _, _ = a.Inspect(t.Context(), self) }()
		_ = addr.Send(t.Context(), a, &testpb.Ping{N: 2})
		synctest.Wait() // the first Inspect asked, the message queued
		close(hold)
		if after := <-handled; after != 1 {
			t.Fatalf("the message waited for %d Inspects, want 1", after)
		}
	})
}

// A process told to exit as its inspect function runs still answers the
// Inspect it took: the Inspect waits for the answer rather than say
// ErrNoProc.
func TestInspectOfAProcessExitingAsItAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		entered, release := make(chan struct{}), make(chan struct{})
		addr, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			_, err := p.Receive()
			return err
		}, proc.WithInspect(func() map[string]string {
			close(entered)
			<-release
			return map[string]string{"k": "v"}
		}))
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan error, 1)
		var state map[string]string
		go func() {
			var err error
			state, err = a.Inspect(t.Context(), addr.PID())
			got <- err
		}()
		<-entered
		if err := a.Exit(t.Context(), addr, "stop"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the Inspect has seen the process's ctx end
		close(release)
		if err := <-got; err != nil || state["k"] != "v" {
			t.Fatalf("got %v, %v", state, err)
		}
	})
}

// An inspect function that panics ends its process, as any panic in it
// does, and Inspect says so at once rather than wait on an answer that will
// not come.
func TestInspectOfAProcessThatPanicsAnswering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		a := proctest.NewWith(t, []proctest.Option{hooksOn("a", r.hooks())}, "a").Node("a")
		events := r.listen()
		addr, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			_, err := p.Receive()
			return err
		}, proc.WithInspect(func() map[string]string { panic("inspect") }))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Inspect(ctx(t), addr.PID()); !errors.Is(err, proc.ErrNoProc) || !strings.Contains(err.Error(), "inspect function panicked") {
			t.Fatalf("got %v", err)
		}
		for e := range events {
			if e.kind == "exit" && e.process.PID == addr.PID() {
				if e.reason != "panic: inspect" {
					t.Fatalf("exited with %q", e.reason)
				}
				return
			}
		}
	})
}

func TestOrderingOfSnapshots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		e1, _ := a.Spawn(echo)
		e2, _ := a.Spawn(echo)
		if all := a.Processes(); len(all) != 2 || all[0].PID != e1.PID() || all[1].PID != e2.PID() {
			t.Fatalf("%+v", all)
		}
		for _, peer := range []string{"c", "b"} {
			e, _ := c.Node(peer).Spawn(echo)
			if _, err := e.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
		}
		links := a.Info().Links
		if len(links) != 4 || links[0].Peer.Name != "b" || !links[0].Outbound || links[1].Outbound || links[2].Peer.Name != "c" {
			t.Fatalf("%+v", links)
		}
		if peers := peersOf(a); len(peers) != 2 || peers[0] != "b" {
			t.Fatalf("%v", peers)
		}
		// A local monitor, demonitored.
		w, ch := watcher(t, a)
		ref := w.Monitor(e1)
		if info, _ := a.Process(e1.PID()); info.Watchers != 1 {
			t.Fatalf("%+v", info)
		}
		w.Demonitor(ref)
		if info, _ := a.Process(e1.PID()); info.Watchers != 0 {
			t.Fatalf("%+v", info)
		}
		_ = e1.Send(t.Context(), a, &testpb.Ping{N: 0})
		select {
		case m := <-ch:
			t.Fatalf("unexpected %+v", m)
		case <-time.After(100 * time.Millisecond):
		}
	})
}

// A process counts what it sends and calls, and shows a call it waits on
// while it waits, and no more once the call has returned.
func TestProcessCountsItsSendsAndCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		called, answer := make(chan struct{}), make(chan struct{})
		callee, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			close(called)
			<-answer
			_ = m.Reply(&testpb.Pong{}, nil)
			_, err = p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		sink, _ := collector(t, n)
		gate := make(chan struct{})
		defer close(gate)
		caller, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if err := p.SendTo(sink, &testpb.Ping{}); err != nil {
				return err
			}
			if _, err := callee.Call[*testpb.Pong](context.Background(), p, &testpb.Ping{}); err != nil {
				return err
			}
			<-gate
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		check := func(state proc.State, inFlight uint32) {
			t.Helper()
			synctest.Wait()
			info, _ := n.Process(caller.PID())
			if info.State != state || info.CallsInFlight != inFlight || info.Sent != 2 {
				t.Fatalf("state %v, %d calls in flight, %d sent", info.State, info.CallsInFlight, info.Sent)
			}
		}
		<-called
		check(proc.StateWaitingReply, 1)
		close(answer)
		check(proc.StateRunning, 0)
	})
}

// A call made as the process from another goroutine shows it waiting on a
// reply until every such call has returned, and then where its own
// goroutine is: idle in Receive.
func TestCallsFromOtherGoroutinesLeaveTheStateAsItWas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		answers := []chan struct{}{make(chan struct{}), make(chan struct{})}
		var callees []proc.Addr[*testpb.Ping]
		for _, answer := range answers {
			callee, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				<-answer
				return m.Reply(&testpb.Pong{}, nil)
			})
			if err != nil {
				t.Fatal(err)
			}
			callees = append(callees, callee)
		}
		caller, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for _, callee := range callees {
				go func() { _, _ = callee.Call[*testpb.Pong](context.Background(), p, &testpb.Ping{}) }()
			}
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		check := func(state proc.State, inFlight uint32) {
			t.Helper()
			synctest.Wait()
			if info, _ := n.Process(caller.PID()); info.State != state || info.CallsInFlight != inFlight {
				t.Fatalf("state %v with %d calls in flight, want %v with %d", info.State, info.CallsInFlight, state, inFlight)
			}
		}
		check(proc.StateWaitingReply, 2)
		close(answers[0])
		check(proc.StateWaitingReply, 1)
		close(answers[1])
		check(proc.StateIdle, 0)
	})
}

// All ranges over the processes that ran as it began, by PID, each read as
// the range reaches it: one that has exited by then is not among them.
func TestAllProcesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		for range n.All() {
			t.Fatal("a process of a node with none")
		}
		var addrs []proc.Addr[*testpb.Ping]
		for range 5 {
			a, err := n.Spawn(echo)
			if err != nil {
				t.Fatal(err)
			}
			addrs = append(addrs, a)
		}
		all := n.All()
		for range 2 { // a range begins anew each time
			var got []proc.PID
			for i := range all {
				got = append(got, i.PID)
			}
			if !slices.EqualFunc(got, addrs, func(p proc.PID, a proc.Addr[*testpb.Ping]) bool { return p == a.PID() }) {
				t.Fatalf("ranged over %v, want %v", got, addrs)
			}
		}
		var got []proc.Info
		for i := range all {
			if len(got) == 0 {
				_ = addrs[1].Send(t.Context(), n, &testpb.Ping{N: 0}) // exits
				_, _ = addrs[2].Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 1})
				if _, err := n.Spawn(echo); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
			}
			if got = append(got, i); len(got) == 3 {
				break
			}
		}
		if len(got) != 3 || got[0].PID != addrs[0].PID() || got[1].PID != addrs[2].PID() || got[2].PID != addrs[3].PID() {
			t.Fatalf("ranged over %+v", got)
		}
		if got[1].Received != 1 {
			t.Fatalf("a process has received %d as the range reached it, want 1", got[1].Received)
		}
	})
}

// The mailboxes of a node as the snapshots of its processes have them: how
// many hold items, how many items, and whose are the most, the nearest a limit
// and the oldest, the first by PID of those alike.
func TestMailboxes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		if got := n.Mailboxes(); !reflect.DeepEqual(got, proc.MailboxesInfo{}) {
			t.Fatalf("a node with no process: %+v", got)
		}
		gates := map[proc.PID]chan struct{}{}
		var addrs []proc.Addr[*testpb.Ping]
		spawn := func(limit int) proc.Addr[*testpb.Ping] {
			gate := make(chan struct{})
			a, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				for {
					select {
					case <-gate:
					case <-p.Context().Done():
						return nil
					}
					if _, err := p.Receive(); err != nil {
						return err
					}
				}
			}, proc.WithMailboxLimit(limit))
			if err != nil {
				t.Fatal(err)
			}
			gates[a.PID()], addrs = gate, append(addrs, a)
			return a
		}
		check := func(when string) {
			t.Helper()
			synctest.Wait()
			var want proc.MailboxesInfo
			share := func(i proc.Info) float64 { return float64(i.Mailbox.Depth) / float64(max(i.Mailbox.Limit, 1)) }
			for _, i := range n.Processes() {
				if i.Mailbox.Depth == 0 {
					continue
				}
				want.Holding++
				want.Queued += i.Mailbox.Depth
				if i.Mailbox.Depth > want.Deepest.Mailbox.Depth {
					want.Deepest = i
				}
				if i.Mailbox.Limit > 0 && (i.Mailbox.Depth >= 10 || i.Mailbox.OldestAge >= 100*time.Millisecond) && share(i) > share(want.Fullest) {
					want.Fullest = i
				}
				if i.Mailbox.OldestAge > want.Oldest.Mailbox.OldestAge || want.Oldest.PID.ID == 0 {
					want.Oldest = i
				}
			}
			if got := n.Mailboxes(); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s:\n%+v, want\n%+v", when, got, want)
			}
		}
		send := func(a proc.Addr[*testpb.Ping], k int) {
			for range k {
				if err := a.Send(t.Context(), n, &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Second)
			}
		}
		for i := range 200 {
			spawn([]int{0, 10, 40}[i%3])
		}
		check("with no mail")
		old, full, deep, late := addrs[150], addrs[100], addrs[60], addrs[120]
		if err := old.Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		check("with one item of age zero")
		time.Sleep(time.Second)
		check("with one item")
		send(full, 9)      // of 10
		send(deep, 30)     // of no limit
		send(late, 30)     // as deep, and after it
		send(addrs[10], 9) // as full
		send(addrs[2], 20) // of 40
		check("with mail")
		if got := n.Mailboxes(); got.Holding != 6 || got.Queued != 99 || got.Deepest.PID != deep.PID() || got.Fullest.PID != addrs[10].PID() || got.Oldest.PID != old.PID() {
			t.Fatalf("%+v", got)
		}
		send(spawn(0), 1) // its item came sooner after it than any other
		check("with a process that started late")
		// One that is full for a moment does not hide one that is nearly so,
		// unless it is so with many items.
		atOnce := func(a proc.Addr[*testpb.Ping], k int) {
			for range k {
				if err := a.Send(t.Context(), n, &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
			}
		}
		flooded := spawn(9)
		atOnce(flooded, 9)
		check("with one full of nine in passing")
		if got := n.Mailboxes(); got.Fullest.PID != addrs[10].PID() {
			t.Fatalf("%+v", got.Fullest)
		}
		if err := n.Exit(t.Context(), flooded.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		flooded = spawn(10)
		atOnce(flooded, 10)
		check("with one full of ten")
		if got := n.Mailboxes(); got.Fullest.PID != flooded.PID() {
			t.Fatalf("%+v", got.Fullest)
		}
		if err := n.Exit(t.Context(), flooded.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		brief := spawn(1)
		atOnce(brief, 1)
		time.Sleep(100*time.Millisecond - 1)
		check("with one full in passing")
		if got := n.Mailboxes(); got.Fullest.PID != addrs[10].PID() {
			t.Fatalf("%+v", got.Fullest)
		}
		time.Sleep(time.Nanosecond)
		check("with one full that stays so")
		if got := n.Mailboxes(); got.Fullest.PID != brief.PID() {
			t.Fatalf("%+v", got.Fullest)
		}
		for range 30 {
			gates[deep.PID()] <- struct{}{}
		}
		gates[old.PID()] <- struct{}{}
		check("with the deepest and the oldest taken")
		if err := n.Exit(t.Context(), late.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		check("with the next deepest gone")
	})
}

// What exits while a node's mailboxes are looked at is not counted once it
// has, and the process named runs, or none is.
func TestMailboxesWhileTheNodeRuns(t *testing.T) {
	n := lone(t, proc.Config{})
	var churn sync.WaitGroup
	for range 4 {
		churn.Go(func() {
			for range 500 {
				a, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error { <-p.Context().Done(); return nil }, proc.WithMailboxLimit(4))
				if err != nil {
					t.Error(err)
					return
				}
				for range 3 {
					_ = a.Send(t.Context(), n, &testpb.Ping{})
				}
				if err := n.Exit(t.Context(), a.PID(), "done"); err != nil {
					t.Error(err)
				}
				_, _ = n.Wait(t.Context(), a.PID())
			}
		})
	}
	ended := make(chan struct{})
	go func() { churn.Wait(); close(ended) }()
	for running := true; running; {
		select {
		case <-ended:
			running = false
		default:
		}
		got := n.Mailboxes()
		// What is named is as it was picked, whatever became of it since.
		if deep, old := got.Deepest.Mailbox.Depth, got.Oldest.Mailbox.Depth; got.Queued > 3*got.Holding || deep > 3 ||
			(deep > 0) != (got.Holding > 0) || (old > 0) != (got.Holding > 0) || got.Deepest.Mailbox.Peak < deep {
			t.Fatalf("%+v", got)
		}
	}
	if got := n.Mailboxes(); !reflect.DeepEqual(got, proc.MailboxesInfo{}) {
		t.Fatalf("once each has exited: %+v", got)
	}
}

// A process shows the calls it waits on, oldest first: whom each is to, the
// type of its request and since when, until it returns, however it does.
// Guards I47.
func TestCallsAProcessWaitsOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		type call struct {
			to     proc.Addr[proto.Message]
			req    proto.Message
			answer chan struct{}
			cancel context.CancelFunc
			want   proc.CallInfo
		}
		silent := func(n *proc.Node, opts ...proc.SpawnOption) (proc.Addr[proto.Message], chan struct{}) {
			answer := make(chan struct{})
			to, err := n.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				select {
				case <-answer:
					return m.Reply(&testpb.Pong{}, nil)
				case <-p.Context().Done():
					return nil
				}
			}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			return to, answer
		}
		var planned, calls []*call
		add := func(to proc.Addr[proto.Message], answer chan struct{}, req proto.Message, want proc.CallInfo) {
			planned = append(planned, &call{to: to, req: req, answer: answer, want: want})
		}
		here, answer := silent(a)
		add(here, answer, &testpb.Ping{}, proc.CallInfo{To: here.PID(), Type: "braid.proc.test.v1.Ping"})
		_, answer = silent(a, proc.WithName("db"))
		add(proc.AddrOf[proto.Message](proc.Name{Name: "db", Node: "a"}), answer, &testpb.Pong{}, proc.CallInfo{To: proc.PID{Node: "a"}, Name: "db", Type: "braid.proc.test.v1.Pong"})
		there, answer := silent(c.Node("b"))
		add(there, answer, wrapperspb.String("x"), proc.CallInfo{To: there.PID(), Type: "google.protobuf.StringValue"})
		last, answer := silent(a)
		add(last, answer, &testpb.Ping{}, proc.CallInfo{To: last.PID(), Type: "braid.proc.test.v1.Ping"})

		caller := make(chan *proc.Process[proto.Message])
		if _, err := a.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
			caller <- p
			_, err := p.Receive()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		p := <-caller
		check := func(when string) {
			t.Helper()
			synctest.Wait()
			info, _ := a.Process(p.PID())
			same := func(got proc.CallInfo, want *call) bool {
				since := got.Since
				got.Since = want.want.Since
				return got == want.want && since.Equal(want.want.Since)
			}
			if int(info.CallsInFlight) != len(calls) || !slices.EqualFunc(info.Calls, calls, same) {
				t.Fatalf("%s, %d calls are in flight: %+v", when, info.CallsInFlight, info.Calls)
			}
		}
		check("with no call made")
		start := func(c *call) {
			t.Helper()
			time.Sleep(time.Second)
			ctx, cancel := context.WithCancel(t.Context())
			c.cancel, c.want.Since = cancel, time.Now()
			go func() { _, _ = c.to.Call[*testpb.Pong](ctx, p, c.req) }()
			calls = append(calls, c)
			check("with one more call made")
		}
		end := func(i int, how func(*call)) {
			t.Helper()
			how(calls[i])
			calls = slices.Delete(calls, i, i+1)
			check("after one ended")
		}
		answered := func(c *call) { close(c.answer) }
		for _, c := range planned[:3] {
			start(c)
		}
		end(1, answered)
		end(1, answered)
		start(planned[3]) // the newest call ended; append after the one still waiting
		end(0, func(c *call) { c.cancel(); defer close(c.answer) })
		end(0, answered)
	})
}

// A snapshot has the 16 oldest of the calls a process waits on, and says how
// many there are.
// Guards I47.
func TestManyCallsAProcessWaitsOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		silent, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-p.Context().Done()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		caller, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for i := range 20 {
				ctx := ctx
				if i > 0 {
					ctx = p.Context()
				}
				go func() { _, _ = silent.Call[*testpb.Pong](ctx, p, &testpb.Ping{}) }()
				time.Sleep(time.Second)
			}
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Second)
		check := func(first, inFlight int) {
			t.Helper()
			info, _ := n.Process(caller.PID())
			if int(info.CallsInFlight) != inFlight || len(info.Calls) != 16 {
				t.Fatalf("%d of %d calls in flight, want 16 of %d", len(info.Calls), info.CallsInFlight, inFlight)
			}
			for i, c := range info.Calls {
				if want := began.Add(time.Duration(first+i) * time.Second); !c.Since.Equal(want) {
					t.Fatalf("call %d began at %v, want %v", i, c.Since, want)
				}
			}
		}
		check(0, 20)
		cancel()
		synctest.Wait()
		check(1, 19)
	})
}

// A process shows how many calls to it have no answer: queued, taken, and
// those whose caller has given up.
// Guards I47.
func TestCallsNotAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		answer := make(chan struct{})
		callee, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				<-answer
				_ = m.Reply(&testpb.Pong{}, nil)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		check := func(want int) {
			t.Helper()
			synctest.Wait()
			if info, _ := a.Process(callee.PID()); info.Unanswered != want {
				t.Fatalf("%d calls are not answered, want %d", info.Unanswered, want)
			}
		}
		check(0)
		_ = callee.Send(t.Context(), a, &testpb.Ping{})
		check(0)
		ctx, cancel := context.WithCancel(t.Context())
		for _, from := range []*proc.Node{a, a, c.Node("b")} {
			go func() { _, _ = callee.Call[*testpb.Pong](ctx, from, &testpb.Ping{}) }()
		}
		check(3)
		cancel()
		check(3)
		answer <- struct{}{} // the message, and takes the first call
		check(3)
		answer <- struct{}{}
		check(2)
		close(answer)
		check(0)
	})
}

// Snapshots are taken while a process's goroutines call, oldest first in
// each. A request is the callee's while it has it and the caller's again
// after, and either may change it: the race detector sees that no snapshot
// reads it.
// Guards I47.
func TestSnapshotsWhileAProcessCalls(t *testing.T) {
	n := lone(t, proc.Config{})
	e, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			proto.Reset(m.Body)
			_ = m.Reply(&testpb.Pong{}, nil)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	caller, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		var calls sync.WaitGroup
		for range 8 {
			calls.Go(func() {
				req := &testpb.Ping{}
				for range 200 {
					proto.Reset(req)
					req.N = 1
					if _, err := e.Call[*testpb.Pong](p.Context(), p, req); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		calls.Wait()
		close(done)
		_, err := p.Receive()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for seen := 0; ; seen++ {
		info, _ := n.Process(caller.PID())
		if len(info.Calls) != int(info.CallsInFlight) || len(info.Calls) > 8 {
			t.Fatalf("snapshot %d has %d of %d calls", seen, len(info.Calls), info.CallsInFlight)
		}
		if !slices.IsSortedFunc(info.Calls, func(a, b proc.CallInfo) int { return a.Since.Compare(b.Since) }) {
			t.Fatalf("snapshot %d is out of order: %+v", seen, info.Calls)
		}
		for _, c := range info.Calls {
			if c.To != e.PID() || c.Type != "braid.proc.test.v1.Ping" {
				t.Fatalf("snapshot %d has the call %+v", seen, c)
			}
		}
		select {
		case <-done:
			if info, _ := n.Process(caller.PID()); info.CallsInFlight != 0 || info.Calls != nil {
				t.Fatalf("with every call returned, %+v are in flight", info.Calls)
			}
			return
		default:
		}
	}
}

type stateHooks struct {
	spawned, exited chan proc.Info
}

// hooks are its methods, as Hooks.
func (h stateHooks) hooks() proc.Hooks { return proc.Hooks{OnSpawn: h.OnSpawn, OnExit: h.OnExit} }

func (h stateHooks) OnSpawn(i proc.Info)          { h.spawned <- i }
func (h stateHooks) OnExit(i proc.Info, _ string) { h.exited <- i }

// A process is running from its spawn, not idle: it is not in Receive. One
// exiting stays exiting while a call it made from another goroutine waits.
func TestStateFromSpawnToExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := stateHooks{spawned: make(chan proc.Info, 2), exited: make(chan proc.Info, 2)}
		n := lone(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		answer := make(chan struct{})
		defer close(answer)
		callee, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			<-answer
			return m.Reply(&testpb.Pong{}, nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		if i := <-h.spawned; i.State != proc.StateRunning {
			t.Fatalf("spawned %v", i.State)
		}
		calling := make(chan struct{})
		if _, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			go func() { _, _ = callee.Call[*testpb.Pong](context.Background(), p, &testpb.Ping{}) }()
			for {
				if info, _ := n.Process(p.PID()); info.CallsInFlight == 1 {
					close(calling)
					return nil
				}
				time.Sleep(time.Millisecond)
			}
		}); err != nil {
			t.Fatal(err)
		}
		<-h.spawned
		<-calling
		if i := <-h.exited; i.State != proc.StateExiting || i.CallsInFlight != 1 {
			t.Fatalf("exited %v with %d calls in flight", i.State, i.CallsInFlight)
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

// A link counts the envelopes it carries, and the bytes of their message
// bodies, each way.
func TestLinksCountWhatTheyCarry(t *testing.T) {
	t.Run("a message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := proctest.New(t, "a", "b")
			a, b := c.Node("a"), c.Node("b")
			to, got := collector(t, b)
			m := wrapperspb.Bytes(make([]byte, 100))
			if err := to.Send(t.Context(), a, m); err != nil {
				t.Fatal(err)
			}
			recv(t, got)
			synctest.Wait()
			out, _ := outbound(a)
			in, _ := inboundFrom(b, "a")
			for _, l := range []proc.LinkInfo{out, in} {
				if l.Messages != 1 || l.Bytes != uint64(proto.Size(m)) {
					t.Fatalf("%+v, want a message of %d bytes", l, proto.Size(m))
				}
			}
		})
	})
	t.Run("a frame of two", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			to, got := collector(t, a)
			l, _ := linkAs(t, cc, 2, 0)
			var bytes int
			var envs []*procv1.Envelope
			var types []string
			for _, m := range []proto.Message{&testpb.Ping{N: 1}, wrapperspb.Bytes(make([]byte, 300))} {
				body, err := proto.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				bytes += len(body)
				// to's incarnation, a's own, is 0 on the wire.
				envs = append(envs, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, ToId: to.PID().ID,
					BodyType: uint32(len(envs) + 1), Body: body})
				types = append(types, string(proto.MessageName(m)))
			}
			if err := l.stream.Send(&procv1.Frame{Envelopes: envs, BodyTypes: types}); err != nil {
				t.Fatal(err)
			}
			recv(t, got)
			recv(t, got)
			synctest.Wait()
			if in, _ := inbound(a); in.Messages != 2 || in.Bytes != uint64(bytes) {
				t.Fatalf("%+v, want 2 messages of %d bytes", in, bytes)
			}
		})
	})
}
