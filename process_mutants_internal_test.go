package proc

import (
	"testing"
	"testing/synctest"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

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
