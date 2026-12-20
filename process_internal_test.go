package proc

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"runtime/pprof"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Stop cancels a receiver even before the parent's cancellation reaches it.
func TestStopCancelsTheReceiverDirectly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		defer n.cancel()
		n.cancel = func() {} // delay propagation until Stop returns
		if _, err := n.Spawn(func(p *Process[*testpb.Ping]) error {
			_, err := p.ReceiveTimeout(time.Second)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("ReceiveTimeout: %v, want cancellation", err)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

// A link's Down that arrives after Unlink took the link is dropped; Link
// from a process that has exited, or to itself by name, does nothing.
func TestLinkEdges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, name: "me", mbox: newMailbox()}
		p.ctx, p.cancel = n.ctx, func(error) { t.Fatal("ended by an unlinked process") }
		n.mu.Lock()
		n.procs.store(p)
		n.mu.Unlock()
		t.Cleanup(func() { n.mu.Lock(); n.procs.delete(5); n.mu.Unlock() })

		r := Ref{Node: "a", ID: 99}
		p.links = map[Ref]monitorTarget{r: {pid: PID{Node: "b", Incarnation: 2, ID: 7}}}
		delete(p.links, r) // as Unlink does, before the Down comes
		n.deliverDown(PID{Node: "b", Incarnation: 2, ID: 7}, p.pid, r.ID, "boom")
		if p.mbox.len() != 0 {
			t.Fatal("a Down for an unlinked process was delivered")
		}

		p.Link(Name{Node: "a", Name: "me"})
		if len(p.links) != 0 {
			t.Fatal("linked to itself by name")
		}
		p.exited = true
		p.Link(PID{Node: "a", Incarnation: 1, ID: 6})
		if len(p.links) != 0 {
			t.Fatal("an exited process linked")
		}
	})
}

// A link or monitor still on its way when its process exits does not stay
// on the target, even when the exit took it back before it arrived: it is
// taken back again once placed. Here the target's lock keeps the watch from
// being placed until the exit has taken it back.
func TestWatchPlacedAsTheWatcherExits(t *testing.T) {
	// On real time, not in a synctest bubble: a goroutine waiting on the
	// target's lock does not count as waiting in one, so its clock would
	// never move for the polls below.
	func() {
		for _, link := range []bool{false, true} {
			n := newTestNode(t, "a")
			target := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 6}, mbox: newMailbox()}
			p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
			n.mu.Lock()
			n.procs.store(target)
			n.mu.Unlock()
			target.mu.Lock()
			placed := make(chan struct{})
			go func() {
				if link {
					p.Link(target.pid)
				} else {
					p.Monitor(target.pid)
				}
				close(placed)
			}()
			for { // on its way: in p's maps, held at the target
				p.mu.Lock()
				held := len(p.links)+len(p.monitors) == 1
				if held { // the exit, which has taken it back already
					p.exited, p.links, p.monitors = true, nil, nil
				}
				p.mu.Unlock()
				if held {
					break
				}
				time.Sleep(time.Millisecond)
			}
			target.mu.Unlock()
			<-placed
			if len(target.watchers) != 0 {
				t.Fatalf("link %v: left on the target", link)
			}
			n.mu.Lock()
			n.procs.delete(6)
			n.mu.Unlock()
		}
	}()
}

// An Unlink can take the watch back before its MONITOR reaches the peer.
func TestRemoteWatchTakenBackInFlight(t *testing.T) {
	n := newTestNode(t, "a")
	l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 1})
	p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}}
	target := monitorTarget{pid: PID{Node: "b", Incarnation: 1, ID: 6}}
	ref := n.newRef()
	p.placeWatch(target, ref, func() bool { return true }) // placed but no longer held

	sent := l.q.drain()
	if len(sent) != 2 || sent[0].GetKind() != procv1.Kind_KIND_MONITOR ||
		sent[1].GetKind() != procv1.Kind_KIND_DEMONITOR ||
		sent[1].GetToId() != target.pid.ID || sent[1].GetRef() != ref.ID {
		t.Fatalf("want monitor then demonitor for %v, got %v", ref, sent)
	}
}

// Demonitor sends one DEMONITOR, addressed as the monitor was: by PID or by
// name. It used to send a second, addressed by an empty name.
func TestDemonitorSendsOneEnvelope(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 1})
		targets := []Target{PID{Node: "b", Incarnation: 1, ID: 5}, Name{Node: "b", Name: "x"}}
		done := make(chan struct{})
		if _, err := n.Spawn(func(p *Process[*procv1.Hello]) error {
			for _, target := range targets {
				p.Demonitor(p.Monitor(target))
			}
			close(done)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		<-done
		sent := l.q.drain()
		if len(sent) != 4 {
			t.Fatalf("sent %d envelopes: %v", len(sent), sent)
		}
		for i, target := range targets {
			m, d := sent[2*i], sent[2*i+1]
			if m.GetKind() != procv1.Kind_KIND_MONITOR || d.GetKind() != procv1.Kind_KIND_DEMONITOR ||
				d.incarnation != m.incarnation || d.GetToId() != m.GetToId() ||
				d.GetToName() != m.GetToName() || d.GetRef() != m.GetRef() {
				t.Errorf("%v: monitor %v, demonitor %v", target, m, d)
			}
		}
	})
}

// ownDone is a ctx whose Done is a channel of its own, so that a ctx made
// under it is watched by a goroutine of the context package until either
// ends.
type ownDone struct {
	context.Context
	done chan struct{}
}

func (c ownDone) Done() <-chan struct{} { return c.done }

// watchers counts the goroutines the context package started for ctxs this
// goroutine made, as ownDone makes it.
func watchers() int {
	self := make([]byte, 64)
	self = self[:runtime.Stack(self, false)]
	id, _, _ := bytes.Cut(bytes.TrimPrefix(self, []byte("goroutine ")), []byte(" "))
	var all bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&all, 2)
	return bytes.Count(all.Bytes(), []byte("created by context.(*cancelCtx).propagateCancel in goroutine "+string(id)+"\n"))
}

// A call going back to the pool must not keep either neighbour alive.
func TestAnEndedCallKeepsNoOtherCall(t *testing.T) {
	p := newProc[*testpb.Ping](newTestNode(t, "a"), spawnOpts{}, nil)
	first := p.callBegins(dest{name: "one"}, &testpb.Ping{})
	middle := p.callBegins(dest{name: "two"}, &testpb.Ping{})
	last := p.callBegins(dest{name: "three"}, &testpb.Ping{})
	p.callEnds(middle)
	if *middle != (madeCall{}) || first.newer != last || last.older != first {
		t.Fatal("ended call not cleared or still linked")
	}
	p.callEnds(last)
	if p.calls.newest != first || first.newer != nil {
		t.Fatal("ended call still the newest")
	}
	p.callEnds(first)
	if p.calls != (madeCalls{}) {
		t.Fatal("empty list still holds a call")
	}
}

// A mailbox's buffer outlives what it held: a message taken stays in it no
// longer.
func TestAMailboxKeepsNoMessageItGave(t *testing.T) {
	q := newMailbox()
	for range 2 {
		q.push(item{body: &testpb.Ping{}})
	}
	q.tryPop()
	if len(q.out) != 2 || q.out[0].body != nil || q.out[1].body == nil {
		t.Fatalf("a mailbox of 2 that gave one holds %v", q.out)
	}
}

// A link's list of the mailboxes it owes a signal outlives them: one it has
// signalled stays in it no longer.
func TestALinkKeepsNoMailboxItSignalled(t *testing.T) {
	var w wakes
	w.add(newMailbox())
	w.signal()
	if kept := w.boxes[:cap(w.boxes)]; len(kept) == 0 || kept[0] != nil {
		t.Fatalf("holds %v", kept)
	}
}

// A snapshot can run as soon as admitChild releases the node's lock.
func TestInfoCountsASpawnAtAdmission(t *testing.T) {
	n := newTestNode(t, "a")
	p := newProc[*testpb.Ping](n, spawnOpts{}, nil)
	if _, err := n.admitChild(p, nil, spawnOpts{}); err != nil {
		t.Fatal(err)
	}
	i := n.Info()
	go p.run(func() error { return nil })
	if i.Processes != 1 || i.Spawned != 1 || i.Exited != 0 {
		t.Fatalf("at admission: %d running, %d spawned, %d exited", i.Processes, i.Spawned, i.Exited)
	}
}

// A spawn that fails ends the ctx it made for the process, which nothing
// then waits on until Stop.
func TestAFailedSpawnEndsItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		done := make(chan struct{})
		context.AfterFunc(n.ctx, func() { close(done) })
		n.ctx = ownDone{Context: n.ctx, done: done}
		run := func(p *Process[*procv1.Hello]) error { _, err := p.Receive(); return err }
		if _, err := n.Spawn(run, WithName("x")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := watchers(); got != 1 { // the running process's
			t.Fatalf("%d ctxs watched, want 1", got)
		}
		if _, err := n.Spawn(run, WithName("x")); !errors.Is(err, ErrNameTaken) {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := watchers(); got != 1 {
			t.Fatalf("%d ctxs watched after a failed spawn, want 1", got)
		}
	})
}

// A Down received leaves nothing due behind it: the record of a monitor
// that fired lasts until its Down is taken.
func TestAReceivedDownLeavesNothingDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		target, err := n.Spawn(func(p *Process[*testpb.Ping]) error { _, err := p.Receive(); return err })
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 1)
		w, err := n.Spawn(func(p *Process[proto.Message]) error {
			p.Monitor(target.PID())
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m.Down.Reason
			_, err = p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := n.Exit(t.Context(), target.PID(), "bye"); err != nil {
			t.Fatal(err)
		}
		if r := <-got; r != "bye" {
			t.Fatalf("Down %q", r)
		}
		p := n.local(w.PID())
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.downs) != 0 {
			t.Fatalf("due after it was received: %v", p.downs)
		}
	})
}

// An exit that is coming, its process's ctx yet to end, holds mail back: a
// process that wakes meanwhile waits on for the ctx.
// Guards I48.
func TestAnExitThatIsComingHoldsMailBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		got := make(chan error, 1)
		addr, err := n.Spawn(func(p *Process[*procv1.Envelope]) error {
			_, err := p.Receive()
			got <- err
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // it waits in Receive
		p := n.local(addr.PID())
		p.exitComing()
		p.push(item{body: &procv1.Envelope{}})
		synctest.Wait()
		select {
		case err := <-got:
			t.Fatalf("Receive returned %v before the ctx ended", err)
		default:
		}
		p.end(&ExitError{Reason: "bye"})
		if ee, ok := errors.AsType[*ExitError](<-got); !ok || ee.Reason != "bye" {
			t.Fatal("the mail came before the exit")
		}
	})
}

// A ReceiveTimeout whose deadline passes while an exit is coming reports the
// exit, not a timeout, which would say that nothing is queued.
// Guards I48.
func TestATimeoutWaitsForAnExitThatIsComing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		gate, got := make(chan struct{}), make(chan error, 1)
		addr, err := n.Spawn(func(p *Process[*procv1.Envelope]) error {
			<-gate
			_, err := p.ReceiveTimeout(0)
			got <- err
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		p := n.local(addr.PID())
		p.push(item{body: &procv1.Envelope{}})
		p.exitComing()
		close(gate)
		synctest.Wait()
		p.end(&ExitError{Reason: "bye"})
		if err := <-got; err == nil || err.Error() != (&ExitError{Reason: "bye"}).Error() {
			t.Fatalf("got %v", err)
		}
	})
}

// An exit is due before its process's ctx ends, as Exit or Stop ends it: a
// process that saw its ctx end takes no mail first.
// Guards I48.
func TestAnExitIsDueBeforeTheContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, mbox: newMailbox()}
		var atCancel exitState
		p.cancel = func(error) { atCancel = p.exit.Load() }
		p.end(&ExitError{Reason: "bye"})
		if atCancel != exitDue {
			t.Fatalf("Exit ended the ctx in state %d", atCancel)
		}

		addr, err := n.Spawn(func(p *Process[*procv1.Envelope]) error {
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		running, cancel := n.local(addr.PID()), n.cancel
		atCancel = exitNone
		n.cancel = func() { atCancel = running.exit.Load(); cancel() }
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if atCancel != exitDue {
			t.Fatalf("Stop ended the ctx in state %d", atCancel)
		}
	})
}

// The count receive reads without the lock is the number of Inspects
// waiting, as each is asked, taken back, or served.
func TestAsksAreCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, mbox: newMailbox()}
		check := func(when string, want int) {
			t.Helper()
			if got := p.asked.Load(); got != int32(want) || len(p.asks) != want {
				t.Fatalf("%s: counted %d, %d waiting, want %d", when, got, len(p.asks), want)
			}
		}
		r1, r2 := &inspectReq{ch: make(chan map[string]string, 1)}, &inspectReq{ch: make(chan map[string]string, 1)}
		p.ask(r1)
		p.ask(r2)
		check("asked", 2)
		if !p.unask(r1) {
			t.Fatal("not taken back")
		}
		check("one taken back", 1)
		p.serveAsks(false)
		check("served", 0)
		if _, ok := <-r2.ch; !ok {
			t.Fatal("not answered")
		}
	})
}

// Serving one Inspect releases its slot without moving the others.
func TestInspectQueuePopsInPlace(t *testing.T) {
	p := &proc{mbox: newMailbox()}
	a, b, c := new(inspectReq), new(inspectReq), new(inspectReq)
	p.ask(a)
	p.ask(b)
	p.ask(c)
	first := &p.asks[0]
	if p.nextAsk() != a || *first != nil {
		t.Fatal("first Inspect not taken or its slot not cleared")
	}
	if !p.unask(b) || p.nextAsk() != c || p.nextAsk() != nil {
		t.Fatal("remaining Inspects out of order after cancellation")
	}
}

// An Inspect whose ctx ends as its answer comes returns the answer: the
// process took the request, which can no longer be taken back.
func TestInspectKeepsAnAnswerThatCameAsItsCtxEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p := &proc{ctx: t.Context()}
	for range 64 { // select picks the answer or the ctx's end at random
		r := &inspectReq{ch: make(chan map[string]string, 1)}
		r.ch <- map[string]string{"k": "v"}
		if m, err := p.awaitInspect(ctx, r); err != nil || m["k"] != "v" {
			t.Fatalf("got %v, %v", m, err)
		}
	}
}

// The count of Inspects waiting may promise one that was taken back before
// the process took the lock: it then serves none.
func TestServeAsksAfterAnInspectTakenBack(t *testing.T) {
	p := &proc{}
	p.asked.Store(1) // read before the Inspect took its request back
	p.serveAsks(false)
	if p.asked.Load() != 1 {
		t.Fatal("served an Inspect that was taken back")
	}
}
