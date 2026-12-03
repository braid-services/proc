package proc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// stoppingMembership stops its node as its Watch is called, as a Stop that
// ran meanwhile would. Its watch reports a member up late after its ctx
// ended, then ends.
type stoppingMembership struct {
	n    *Node
	late time.Duration
}

func (m stoppingMembership) Watch(ctx context.Context) (<-chan MemberEvent, error) {
	if err := m.n.Stop(context.Background()); err != nil {
		return nil, err
	}
	out := make(chan MemberEvent)
	go func() {
		<-ctx.Done()
		time.Sleep(m.late)
		out <- MemberEvent{Up: true, Member: Member{Name: "x", Incarnation: 1}}
		close(out)
	}()
	return out, nil
}

// memberUps counts OnMemberUp.
type memberUps struct {
	NopHooks
	ups atomic.Int64
}

func (h *memberUps) OnMemberUp(Member) { h.ups.Add(1) }

// A Stop that began while the Membership was being asked to watch does not
// wait for the watch: Start fails at once, and what the watch reports later
// runs no hook, Stop having returned.
// Guards I11, I25.
func TestStartFindsStopBeganWhileWatching(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &memberUps{}
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, Hooks: h})
		if err != nil {
			t.Fatal(err)
		}
		n.cfg.Membership = stoppingMembership{n: n, late: time.Minute}
		start := time.Now()
		if err := n.Start(t.Context()); !errors.Is(err, ErrNodeStopped) || time.Since(start) != 0 {
			t.Fatalf("%v after %v", err, time.Since(start))
		}
		n.mu.Lock()
		watched := n.watched
		n.mu.Unlock()
		if watched != nil {
			t.Fatal("a watch Stop would not wait for is kept")
		}
		time.Sleep(time.Minute) // the watch reports x up, and ends
		synctest.Wait()
		if h.ups.Load() != 0 || len(n.Members()) != 0 {
			t.Fatalf("after Stop: %d member hooks, members %v", h.ups.Load(), n.Members())
		}
	})
}
