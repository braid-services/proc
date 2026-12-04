package proc

import (
	"errors"
	"testing"
	"testing/synctest"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// The answer of a call that asked for a watch can come just before the link
// it came by breaks, and the caller take it only after: the watch worked, so
// its Down comes, with noconnection. A Down that came first keeps its reason.
// Settled, the watch is awaited no longer: a caller's calls leave nothing.
func TestWatchAnsweredBeforeTheLinkBroke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newQueue[item](true)}
		n.procs[p.pid.ID] = p
		watched := PID{Node: "b", Incarnation: 2, ID: 9}
		for _, first := range []string{"", "early"} {
			ref := Ref{Node: "a", ID: n.nextRef.Add(1)}
			if !p.awaitWatch(ref, "b", false) {
				t.Fatal("not awaited")
			}
			if first != "" {
				n.deliverDown(watched, p.pid, ref.ID, first)
			}
			p.noteWatched(ref, watched) // the answer came
			n.nodeDown("b", errors.New("cut"))
			p.settleWatch(ref, true)
			if _, left := p.awaiting[ref]; left {
				t.Fatal("a settled watch is still awaited")
			}
			it, ok := p.mbox.tryPop()
			want := first
			if want == "" {
				want = ReasonNoConnection
			}
			if !ok || it.down == nil || it.down.Ref != ref || it.down.PID != watched || it.down.Reason != want {
				t.Fatalf("%+v, want the Down of %v with %q", it.down, watched, want)
			}
		}
	})
}

// A watch is not placed on a process that has exited, which it could find
// between its exit and its leaving the node's processes.
func TestWatchForAnExitedProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		taker := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newQueue[item](true)}
		c := openCall{from: PID{Node: "b", Incarnation: 2, ID: 7}, ref: 3}
		if ok, _ := taker.queueCall(item{from: c.from, ref: c.ref, watch: true}, nil); !ok {
			t.Fatal("not queued")
		}
		gone := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 6}, exited: true}
		if err := taker.watchFor(c, gone); !errors.Is(err, ErrNoProc) {
			t.Fatal(err)
		}
		if len(gone.watchers) != 0 || !taker.open[c].watched.IsZero() {
			t.Fatal("a watch placed on a process that has exited")
		}
	})
}

// A CallMonitor whose caller exited before the answer came leaves the
// caller's lock free: its watch has nothing to settle.
func TestAWatchSettledAfterItsCallerExitedLeavesItUnlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		type ping = procv1.Hello
		answer := make(chan struct{})
		h, err := n.Spawn(func(p *Process[*ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			<-answer
			return m.Reply(&ping{}, m.Watch(p.PID()))
		})
		if err != nil {
			t.Fatal(err)
		}
		ready, exit := make(chan *Process[*ping], 1), make(chan struct{})
		if _, err := n.Spawn(func(p *Process[*ping]) error {
			ready <- p
			<-exit
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		caller := <-ready
		called := make(chan struct{})
		go func() {
			_, _, _ = h.CallMonitor[*ping](t.Context(), caller, &ping{})
			close(called)
		}()
		synctest.Wait() // h holds the call
		close(exit)
		synctest.Wait() // the caller has exited
		close(answer)
		<-called
		if !caller.mu.TryLock() {
			t.Fatal("the caller is left locked")
		}
		caller.mu.Unlock()
	})
}

// A link call answered with no process ends its caller with noproc, even
// while a link of the caller to the zero PID, made on another goroutine, is
// recorded and its Down not yet delivered: that link is not this one.
func TestALinkCallToNoProcessIsNoOtherLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newQueue[item](true)}
		n.procs[p.pid.ID] = p
		p.trapExit.Store(true)
		p.links = map[Ref]monitorTarget{{Node: "a", ID: 99}: {}}
		ref := Ref{Node: "a", ID: n.nextRef.Add(1)}
		if !p.awaitWatch(ref, "b", true) {
			t.Fatal("not awaited")
		}
		p.settleWatch(ref, true) // answered, naming no process
		if it, ok := p.mbox.tryPop(); !ok || it.exited == nil || it.exited.Reason != ReasonNoProc {
			t.Fatalf("got %+v, want an Exited with noproc", it.exited)
		}
	})
}

// A Down for a watch p no longer holds ends nothing, from no node too: the
// Down of a watch of a target that names no node, taken back on another
// goroutine before it came.
func TestADownForAWatchTakenBackEndsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newQueue[item](true)}
		for _, node := range []string{"", "b"} {
			if _, _, ok := p.dropWatch(Ref{Node: "a", ID: 1}, node, ReasonNoConnection); ok {
				t.Fatalf("a Down from %q ended a watch p does not hold", node)
			}
		}
	})
}
