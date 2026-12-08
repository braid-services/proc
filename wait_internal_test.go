package proc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"
)

// A process that is exiting as Wait finds it, its watchers already taken,
// is ErrNoProc, as one that has exited is.
func TestWaitOnAProcessExiting(t *testing.T) {
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(t.Context()) })
	block := make(chan struct{})
	defer close(block)
	a, err := n.Spawn[proto.Message](func(*Process[proto.Message]) error {
		<-block
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p := n.lookup(a.PID(), "")
	p.mu.Lock()
	p.exited = true // as terminate marks it, before it leaves n.procs
	p.mu.Unlock()
	if _, err := n.Wait(t.Context(), a.PID()); !errors.Is(err, ErrNoProc) {
		t.Fatalf("%v", err)
	}
	n.waitersMu.Lock()
	defer n.waitersMu.Unlock()
	if len(n.waiters) != 0 {
		t.Fatalf("waiters left: %v", n.waiters)
	}
}

// A Down to the node's own PID answers a waiter only from a process of this
// node: one a peer sends, forged or astray, is dropped as it always was.
// The answer takes the waiter out of waiters.
// Guards I26.
func TestWaitIgnoresAPeersDown(t *testing.T) {
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(t.Context()) })
	ch := make(chan string, 1)
	n.waitersMu.Lock()
	n.waiters[7] = ch
	n.waitersMu.Unlock()
	n.deliverDown(PID{Node: "b", Incarnation: 1, ID: 3}, n.PID(), 7, "forged")
	select {
	case reason := <-ch:
		t.Fatalf("answered with %q", reason)
	default:
	}
	n.deliverDown(PID{Node: "a", Incarnation: 1, ID: 3}, n.PID(), 7, "exited")
	if reason := <-ch; reason != "exited" {
		t.Fatalf("answered with %q", reason)
	}
	n.waitersMu.Lock()
	defer n.waitersMu.Unlock()
	if len(n.waiters) != 0 {
		t.Fatalf("waiters left: %v", n.waiters)
	}
}

// A Wait that gives up just as its process exits leaves room for the exit's
// answer, which deliverDown took from waiters before the Wait could: the
// send must not block the exiting process.
func TestAWaitGivenUpLeavesRoomForItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		a, err := n.Spawn(func(p *Process[*testpb.Ping]) error { _, err := p.Receive(); return err })
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		waited := make(chan error, 1)
		go func() { _, err := n.Wait(ctx, a.PID()); waited <- err }()
		synctest.Wait()
		n.waitersMu.Lock()
		var answer chan<- string
		for ref, ch := range n.waiters {
			answer = ch
			delete(n.waiters, ref)
		}
		n.waitersMu.Unlock()
		cancel()
		if err := <-waited; !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		select {
		case answer <- ReasonNormal:
		default:
			t.Fatal("no room for the answer")
		}
	})
}

// An exiting process answers the node's waiters after its other watchers:
// once Wait returns, every process watching it has its Down. The waiter's
// channel is unbuffered here, so the exiting process blocks answering it,
// and what its watchers have heard by then is what they had when Wait
// returned.
// Guards I43.
func TestWaitIsAnsweredAfterTheOtherWatchers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		stop := make(chan struct{})
		target, err := n.Spawn[proto.Message](func(*Process[proto.Message]) error {
			<-stop
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		const watchers = 32
		var heard atomic.Int32
		for range watchers {
			if _, err := n.Spawn[proto.Message](func(p *Process[proto.Message]) error {
				p.Monitor(target.PID())
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					if m.Down != nil {
						heard.Add(1)
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()

		// Waits as many as the watchers, each answered on a channel of no
		// buffer, so the exit stops at the first answered: map order puts one
		// of them after every watcher only by chance.
		chs := make([]chan string, watchers)
		for i := range chs {
			chs[i] = make(chan string)
			ref := n.newRef()
			n.waitersMu.Lock()
			n.waiters[ref.ID] = chs[i]
			n.waitersMu.Unlock()
			if !n.lookup(target.PID(), "").addWatcher(ref, watcher{pid: n.PID()}) {
				t.Fatal("the target exited early")
			}
		}
		close(stop)
		synctest.Wait()
		got := heard.Load()
		reasons := make(chan string, len(chs))
		for _, ch := range chs {
			go func() { reasons <- <-ch }()
		}
		for range chs {
			if reason := <-reasons; reason != ReasonNormal {
				t.Errorf("a waiter was answered %q", reason)
			}
		}
		if got != watchers {
			t.Fatalf("%d of %d watchers had the Down as the first waiter was answered", got, watchers)
		}
	})
}
