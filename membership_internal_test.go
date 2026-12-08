package proc

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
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
	ups atomic.Int64
}

// hooks are its methods, as Hooks.
func (h *memberUps) hooks() Hooks { return Hooks{OnMemberUp: h.OnMemberUp} }

func (h *memberUps) OnMemberUp(Member) { h.ups.Add(1) }

// A Stop that began while the Membership was being asked to watch does not
// wait for the watch: Start fails at once, and what the watch reports later
// runs no hook, Stop having returned.
// Guards I11, I25.
func TestStartFindsStopBeganWhileWatching(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &memberUps{}
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, Hooks: []Hooks{h.hooks()}})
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

// A peer that claims incarnation 0, which no node NewNode makes has, still
// loses its session when Membership reports it gone, as whichever
// incarnation it was.
func TestAPeerOfIncarnationZeroReportedGoneLosesItsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "z", mdIncarnation, "0", mdVersion, strconv.Itoa(protoVersion)))
		fs := &fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}
		defer fs.end()
		served := make(chan error, 1)
		go func() { served <- n.serveLink(fs) }()
		synctest.Wait()
		queuedLink(t, n, NodeID{Name: "z"})
		downs := make(chan *Down, 1)
		if _, err := n.Spawn(func(p *Process[proto.Message]) error {
			p.Monitor(PID{Node: "z", ID: 1})
			m, err := p.Receive()
			if err != nil {
				return err
			}
			downs <- m.Down
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		n.memberEvent(MemberEvent{Member: Member{Name: "z"}})
		synctest.Wait()
		select {
		case d := <-downs:
			if d == nil || d.Reason != ReasonNoConnection {
				t.Fatalf("got %+v", d)
			}
		default:
			t.Fatal("the monitor did not fire")
		}
		n.mu.RLock()
		out, in := n.known("z").out, n.known("z").in
		n.mu.RUnlock()
		if out != nil || in != nil {
			t.Fatal("links left")
		}
		if err := <-served; err != nil {
			t.Fatalf("the inbound link: %v", err)
		}
	})
}
