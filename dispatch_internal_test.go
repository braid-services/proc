package proc

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Guards I30.
func TestDispatchMalformed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		me := n.PID()
		unknown := func(kind procv1.Kind, ref uint64) *procv1.Envelope {
			return &procv1.Envelope{Kind: kind, FromIncarnation: 1, FromId: 1, ToIncarnation: 1, ToId: 1, Ref: ref, Body: []byte{1}}
		}
		noType := bodyTypeOf("no.such.Type")
		n.dispatch(nil, "b", nil, unknown(procv1.Kind_KIND_SEND, 0), noType, nil)
		n.dispatch(nil, "b", nil, unknown(procv1.Kind_KIND_CALL, 1), noType, nil)
		if n.deadLetters.Load() != 2 { // each a dead letter for its type
			t.Fatalf("dead letters %d", n.deadLetters.Load())
		}
		// A reply with an undecodable body fails the pending call with ErrType;
		// one nobody waits for is dropped.
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pending[7] = pc
		n.dispatch(nil, "b", nil, unknown(procv1.Kind_KIND_REPLY, 7), noType, nil)
		if r := <-pc.ch; !errors.Is(r.err, ErrType) {
			t.Fatalf("%v", r.err)
		}
		// So does one whose bytes are not the type it names.
		garbled := unknown(procv1.Kind_KIND_REPLY, 7)
		garbled.Body = []byte{0xff}
		n.pending[7] = pc
		n.dispatch(nil, "b", nil, garbled, bodyTypeOf(string(proto.MessageName(&testpb.Ping{}))), nil)
		if r := <-pc.ch; !errors.Is(r.err, ErrType) {
			t.Fatalf("a garbled reply: %v", r.err)
		}
		n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: 1, Ref: 8, Status: procv1.Status_STATUS_OK}, bodyType{}, nil)
		// A reply to an earlier incarnation of this node leaves a call of this
		// one with the same ref alone.
		stale := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pending[8] = stale
		n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: 0, Ref: 8, Status: procv1.Status_STATUS_OK}, bodyType{}, nil)
		if len(stale.ch) != 0 || n.pending[8] != stale {
			t.Fatal("a reply to an earlier incarnation answered a call")
		}
		delete(n.pending, 8)
		// Down for a process that does not exist, and for a ref it never held.
		n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_DOWN, FromIncarnation: 1, FromId: 1, ToIncarnation: 1, ToId: 1, Ref: 1}, bodyType{}, nil)
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
		n.procs.store(p)
		n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_DOWN, FromIncarnation: 1, FromId: 1, ToIncarnation: p.pid.Incarnation, ToId: p.pid.ID, Ref: 1}, bodyType{}, nil)
		if p.mbox.len() != 0 {
			t.Fatal("unknown ref must not deliver")
		}
		// Delivery to a process whose mailbox is already closed is a dead letter,
		// and a call gets noproc.
		p.accept = func(proto.Message) bool { return true }
		p.mbox.close()
		n.deliver(p.pid, "", item{from: me, body: &testpb.Ping{}}, nil, nil)
		n.deliver(p.pid, "", item{from: me, body: &testpb.Ping{}, ref: 9}, pc.ch, nil)
		if r := <-pc.ch; !errors.Is(r.err, ErrNoProc) {
			t.Fatalf("%v", r.err)
		}
		// So is one a frame brings, which then owes the process no signal.
		var w wakes
		n.deliver(p.pid, "", item{from: me, body: &testpb.Ping{}, ref: 10}, pc.ch, &w)
		if r := <-pc.ch; !errors.Is(r.err, ErrNoProc) || len(w.boxes) != 0 {
			t.Fatalf("%v, %d signals owed", r.err, len(w.boxes))
		}
		// A watcher cannot be added to an exited process.
		p.exited = true
		if p.addWatcher(Ref{}, watcher{pid: me}) {
			t.Fatal("addWatcher on exited")
		}
		n.procs.delete(5)
	})
}

// A call delivered to a process on its way out, which is still listed but
// takes nothing more, is a dead letter answered with ErrNoProc.
func TestACallToAProcessOnItsWayOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		a, err := n.Spawn(func(p *Process[*testpb.Ping]) error { _, err := p.Receive(); return err })
		if err != nil {
			t.Fatal(err)
		}
		p := n.local(a.PID())
		p.mu.Lock()
		p.exited = true // as terminate sets it, before it unlists the process
		p.mu.Unlock()
		reply := make(chan callResult, 1)
		n.deliver(a.PID(), "", item{from: n.PID(), body: &testpb.Ping{}, ref: 1}, reply, nil)
		select {
		case r := <-reply:
			if !errors.Is(r.err, ErrNoProc) {
				t.Fatalf("got %v", r.err)
			}
		default:
			t.Fatal("not answered")
		}
		if d := n.deadLetters.Load(); d != 1 {
			t.Fatalf("%d dead letters", d)
		}
	})
}

// A message from a peer that does not decode is a dead letter for its type,
// whether or not its target exists.
func TestAnUndecodableMessageToNoProcessIsATypeDeadLetter(t *testing.T) {
	h := &hookLog{}
	n := newTestNode(t, "a", h.hooks())
	n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, FromIncarnation: 1, FromId: 1, ToIncarnation: 1, ToId: 99,
		Body: []byte{1}}, bodyTypeOf("no.such.Type"), nil)
	dead := h.log()
	if len(dead) != 1 {
		t.Fatalf("dead letters %q", dead)
	}
	if f := strings.Fields(dead[0]); f[len(f)-1] != ReasonType {
		t.Fatalf("dead letter %q, want reason %q", dead[0], ReasonType)
	}
}

// An answer dispatch makes once the node has stopped starts no dial for it.
func TestAnAnswerOnceStoppedDialsNoOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var dialed atomic.Bool
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1, Resolver: ResolverFunc(func(context.Context, string) (string, error) {
			dialed.Store(true)
			return "", errors.New("no address")
		})})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := n.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		n.mu.Lock()
		n.phase = phaseStopped // as Stop leaves it while its outbound links flush, before it closes the inbound ones
		n.mu.Unlock()
		defer func() { // before the deferred Stop, which then is the first, and tears the node down
			n.mu.Lock()
			n.phase = phaseOpen
			n.mu.Unlock()
		}()
		down := wire(procv1.Kind_KIND_DOWN, PID{Node: "a", Incarnation: 1, ID: 1}, PID{Node: "b", Incarnation: 1, ID: 1}, "")
		if err := n.routeOrCut("b", down, nil, true); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if dialed.Load() {
			t.Fatal("dialed b")
		}
	})
}

// An answer counts only from the peer its request went to: a reply or a
// Down from another peer, with the same ref, answers no call and fires no
// monitor or link; the same answer from the peer the request went to does.
// Guards I17, I21, I30, I31.
func TestAnAnswerCountsOnlyFromItsPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
		p.ctx, p.cancel = n.ctx, func(error) { t.Fatal("ended by a link") }
		p.trapExit.Store(true)
		n.mu.Lock()
		n.procs.store(p)
		n.mu.Unlock()
		t.Cleanup(func() { n.mu.Lock(); n.procs.delete(5); n.mu.Unlock() })
		watched := PID{Node: "b", Incarnation: 2, ID: 7}
		reply := func(ref uint64) *procv1.Envelope {
			return &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: 1, ToId: 5,
				Ref: ref, Status: procv1.Status_STATUS_OK}
		}
		down := func(ref uint64) *procv1.Envelope {
			return &procv1.Envelope{Kind: procv1.Kind_KIND_DOWN, FromIncarnation: 2, FromId: 7, ToIncarnation: 1, ToId: 5,
				Ref: ref, Reason: "gone"}
		}

		// A call to b.
		call := Ref{Node: "a", ID: 11}
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pendingMu.Lock()
		n.pending[call.ID] = pc
		n.pendingMu.Unlock()
		n.dispatch(nil, "c", nil, reply(call.ID), bodyType{}, nil)
		n.pendingMu.Lock()
		pending := n.pending[call.ID] == pc
		n.pendingMu.Unlock()
		if !pending || len(pc.ch) != 0 {
			t.Fatalf("c's reply took b's call: pending %v, %d answers", pending, len(pc.ch))
		}
		n.dispatch(nil, "b", nil, reply(call.ID), bodyType{}, nil)
		if len(pc.ch) != 1 {
			t.Fatalf("b's reply: %d answers", len(pc.ch))
		}

		// A monitor and a link of b's process.
		monitor, link := Ref{Node: "a", ID: 12}, Ref{Node: "a", ID: 13}
		p.monitors = map[Ref]monitorTarget{monitor: {pid: watched}}
		p.links = map[Ref]monitorTarget{link: {pid: watched}}
		n.dispatch(nil, "c", nil, down(monitor.ID), bodyType{}, nil)
		n.dispatch(nil, "c", nil, down(link.ID), bodyType{}, nil)
		if p.mbox.len() != 0 || len(p.monitors) != 1 || len(p.links) != 1 {
			t.Fatalf("c's Downs fired b's watches: %d delivered", p.mbox.len())
		}
		n.dispatch(nil, "b", nil, down(monitor.ID), bodyType{}, nil)
		n.dispatch(nil, "b", nil, down(link.ID), bodyType{}, nil)
		if p.mbox.len() != 2 || len(p.monitors) != 0 || len(p.links) != 0 {
			t.Fatalf("b's Downs: %d delivered", p.mbox.len())
		}
	})
}

// A Down for a watch p does not hold, one taken back before it came, ends
// nothing, from no node too: a ref p holds no watch under reads as the zero
// target, whose node is "".
func TestADownForAWatchTakenBackEndsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
		for _, node := range []string{"", "b"} {
			if _, _, ok := p.dropWatch(Ref{Node: "a", ID: 1}, node); ok {
				t.Fatalf("a Down from %q ended a watch p does not hold", node)
			}
		}
	})
}

// A frame owes an unbounded mailbox its signal, and signals a bounded one at
// once, so that it drains while the frame is dispatched.
func TestABoundedMailboxIsSignalledAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		idle := func(p *Process[*testpb.Ping]) error { <-p.Context().Done(); return nil }
		free, err := n.Spawn[*testpb.Ping](idle)
		if err != nil {
			t.Fatal(err)
		}
		bounded, err := n.Spawn[*testpb.Ping](idle, WithMailboxLimit(4))
		if err != nil {
			t.Fatal(err)
		}
		var w wakes
		for _, to := range []PID{free.PID(), bounded.PID()} {
			n.deliver(to, "", item{from: PID{Node: "b", Incarnation: 1, ID: 1}, body: &testpb.Ping{}}, nil, &w)
		}
		signalled := func(pid PID) bool {
			select {
			case <-n.local(pid).mbox.notify:
				return true
			default:
				return false
			}
		}
		if len(w.boxes) != 1 || w.boxes[0] != n.local(free.PID()).mbox {
			t.Fatalf("%d signals owed, want the unbounded mailbox's", len(w.boxes))
		}
		if signalled(free.PID()) || !signalled(bounded.PID()) {
			t.Fatal("the unbounded mailbox was signalled, or the bounded one was not")
		}
	})
}
