package proc

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Every way a call to a peer can end leaves nothing in pending: an answer
// takes its entry, and a call that ends unanswered removes its own. (A call
// to a process of the node never enters it.)
func TestCallsLeaveNothingPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 2})
		type ping = procv1.Hello
		peer := Addr[*ping]{pid: PID{Node: "b", Incarnation: 2, ID: 1}}
		queued := func() *outEnv {
			for deadline := time.Now().Add(5 * time.Second); waiting(l.q) == 0; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the call was never queued")
				}
			}
			return l.q.drain()[0]
		}

		answered := make(chan error, 1)
		go func() {
			_, err := peer.Call[*ping](t.Context(), n, &ping{})
			answered <- err
		}()
		call := queued()
		reply := &outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, Ref: call.GetRef(), Status: procv1.Status_STATUS_OK}}
		if err := encodeBody(reply, &ping{}); err != nil {
			t.Fatal(err)
		}
		n.dispatch(nil, NodeID{Name: "b", Incarnation: 1}, nil, &reply.Envelope, bodyTypeOf(reply.typeName), nil)
		if err := <-answered; err != nil {
			t.Fatal(err)
		}

		short, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		defer cancel()
		if _, err := peer.Call[*ping](short, n, &ping{}); !errors.Is(err, context.DeadlineExceeded) { // ctx
			t.Fatal(err)
		}
		if _, err := Named[*ping]("", "x").Call[*ping](t.Context(), n, &ping{}); err == nil || err.Error() != "proc: {x@} names no node" { // route: no node
			t.Fatalf("routed to no node: %v", err)
		}
		n.pendingMu.Lock()
		defer n.pendingMu.Unlock()
		if len(n.pending) != 0 {
			t.Fatalf("%d calls left pending", len(n.pending))
		}
	})
}

// Stop fails the local calls open on a process that outlives it, queued or
// taken, and leaves a peer's, whose caller hears of it from its link. The
// process's Reply for one it failed is dropped.
func TestFailLocalCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
		local, peer := make(chan callResult, 1), openCall{from: PID{Node: "b", Incarnation: 2, ID: 7}, ref: 3}
		for _, c := range []struct {
			from PID
			ref  uint64
			ch   chan<- callResult
		}{{n.PID(), 1, local}, {peer.from, peer.ref, nil}} {
			if ok, _ := p.queueCall(item{from: c.from, ref: c.ref}, c.ch, false); !ok {
				t.Fatal("not queued")
			}
		}
		p.failLocalCalls(ErrNodeStopped)
		if r := <-local; !errors.Is(r.err, ErrNodeStopped) {
			t.Fatal(r.err)
		}
		if _, ok := p.open[peer]; !ok || len(p.open) != 1 {
			t.Fatalf("open %v", p.open)
		}
		m := Msg[*procv1.Hello]{From: n.PID(), ref: 1, taker: p}
		if err := m.Reply(&procv1.Hello{}, nil); err != nil || len(local) != 0 {
			t.Fatalf("a Reply after Stop failed the call: %v, %d answers", err, len(local))
		}
	})
}

// A second answer to a local call is dropped rather than block: it cannot
// happen, but a blocked send would hang a process's exit.
// Guards I30.
func TestSecondLocalAnswerIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		ch := make(chan callResult, 1)
		me := n.PID()
		for range 2 {
			if err := n.reply(me, 1, answerTo{ch: ch}, nil, procv1.Status_STATUS_NOPROC, "", false); err != nil {
				t.Fatal(err)
			}
		}
		if r := <-ch; !errors.Is(r.err, ErrNoProc) {
			t.Fatal(r.err)
		}
	})
}

// A call Stop fails is taken, as by any answer: a session's end that a hook
// held up past a Stop cut short finds it answered.
// Guards I30.
func TestACallThatStopFailsIsTaken(t *testing.T) {
	n := newTestNode(t, "a")
	pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
	n.pending[7] = pc
	n.failCalls()
	if r := <-pc.ch; !errors.Is(r.err, ErrNodeStopped) {
		t.Fatal(r.err)
	}
	if n.takePending(7) != nil {
		t.Fatal("left for another answer")
	}
}

// A local call gives up when its ctx ends; an answer after that goes into
// its channel, where nothing waits for it.
func TestLocalCallGivesUpWithItsCtx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		type ping = procv1.Hello
		ctx, cancel := context.WithCancel(t.Context())
		late, replied := make(chan struct{}), make(chan error, 1)
		p, err := n.Spawn(func(p *Process[*ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			cancel() // the caller gives up once the call is taken
			<-late
			replied <- m.Reply(&ping{}, nil)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Call[*ping](ctx, n, &ping{}); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		close(late)
		if err := <-replied; err != nil {
			t.Fatal(err)
		}
	})
}

// So does a call to a peer that ends with its ctx just as its answer is
// taken from pending.
func TestACallGivenUpLeavesRoomForItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		queuedLink(t, n, NodeID{Name: "b", Incarnation: 1})
		ctx, cancel := context.WithCancel(t.Context())
		called := make(chan error, 1)
		go func() {
			_, err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Call[*testpb.Pong](ctx, n, &testpb.Ping{})
			called <- err
		}()
		synctest.Wait()
		n.pendingMu.Lock()
		refs := slices.Collect(maps.Keys(n.pending))
		n.pendingMu.Unlock()
		pc := n.takePending(refs[0]) // as an answer does
		cancel()
		if err := <-called; !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		select {
		case pc.ch <- callResult{}:
		default:
			t.Fatal("no room for the answer")
		}
	})
}
