package proc

import (
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// sessionStream hands over the Hello the server sends.
type sessionStream struct {
	*fakeStream
	hello chan *procv1.Hello
}

func (s sessionStream) Send(f *procv1.Frame) error {
	s.hello <- f.GetEnvelopes()[0].GetHello()
	return nil
}

// A peer that dials with more ended sessions than this node counts ended one
// that this node did not see end: the links of that session go, and fail
// what was pending on them, and this node takes the peer's count, which its
// Hello carries back.
// Guards I08.
func TestLinkFromAPeerThatEndedItsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		n.mu.Lock()
		n.record("b").newest = 2
		n.mu.Unlock()
		queuedLink(t, n, NodeID{Name: "b", Incarnation: 2})
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pendingMu.Lock()
		n.pending[1] = pc
		n.pendingMu.Unlock()

		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(
			mdNode, "b", mdIncarnation, "2", mdVersion, strconv.Itoa(protoVersion), mdSession, "3"))
		fs := sessionStream{&fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}, make(chan *procv1.Hello, 1)}
		served := make(chan error, 1)
		go func() { served <- n.serveLink(fs) }()
		if h := <-fs.hello; h.GetSession() != 3 {
			t.Fatalf("the Hello counts %d ended sessions", h.GetSession())
		}
		if r := <-pc.ch; !errors.Is(r.err, ErrNoConnection) || !strings.Contains(r.err.Error(), "it ended its session with a") {
			t.Fatalf("pending call: %v", r.err)
		}
		synctest.Wait()
		n.mu.Lock()
		epoch, in := n.known("b").epochs, n.known("b").in
		n.mu.Unlock()
		if epoch != 3 || in == nil {
			t.Fatalf("epoch %d, inbound link %v", epoch, in)
		}
		fs.end()
		if err := <-served; err != nil {
			t.Fatal(err)
		}
	})
}

// A link held in serveLink while the node drops its peer, by Disconnect or
// on Membership's word that the peer left, from an incarnation it saw
// replaced meanwhile, stays refused: neither lifts the fence, so the link
// does not go in as a restart and take back the session count.
// Guards I04, I09.
func TestAHeldLinkOfAReplacedIncarnationStaysFenced(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(*Node)
	}{
		{"Disconnect", func(n *Node) { n.Disconnect("b") }},
		{"member gone", func(n *Node) { n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 2}}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newSettleEnv(t)
				close(e.h.release) // no dead letter is held
				e.n.mu.Lock()
				e.n.record("b").settling++ // a change to b's links is under way
				e.n.mu.Unlock()
				_, served := e.stream(t, "1") // b#1's link: its Hello sent, it waits
				synctest.Wait()
				e.links(t, 2) // meanwhile b#2's links went in
				e.n.mu.Lock()
				_, stale := e.n.meet(NodeID{Name: "b", Incarnation: 2})
				e.n.mu.Unlock()
				if stale != nil {
					t.Fatal(stale)
				}
				tc.drop(e.n)
				e.n.mu.Lock()
				ended := e.n.known("b").epochs
				e.n.mu.Unlock()
				e.n.settle("b") // the change is done: the held link wakes
				synctest.Wait()
				e.n.mu.Lock()
				in, epoch, newest := e.n.known("b").in, e.n.known("b").epochs, e.n.known("b").newest
				e.n.mu.Unlock()
				var err error
				select {
				case err = <-served:
				default: // serveLink has not returned: the link went in, or still waits
					t.Fatalf("not refused: an inbound link %t, %d sessions ended (%d after the drop), newest %d", in != nil, epoch, ended, newest)
				}
				if status.Code(err) != codes.FailedPrecondition || in != nil || epoch != ended || newest != 2 {
					t.Fatalf("served %v, an inbound link %t, %d sessions ended (%d after the drop), newest %d", err, in != nil, epoch, ended, newest)
				}
			})
		})
	}
}
