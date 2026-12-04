package proc

import (
	"io"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// helloStream reports the Hello it sends.
type helloStream struct {
	*fakeStream
	hello chan struct{}
}

func (h helloStream) Send(*procv1.Frame) error {
	close(h.hello)
	return nil
}

// A dial that reached b#2 drops a's links with b#1 before its link goes in.
// If a hears b#3 is up meanwhile, the dial is refused.
// Guards I05, I09.
func TestDialRefusedWhenANewerIncarnationCameMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		e.links(t, 1)
		admitted := make(chan error, 1)
		go func() {
			e.n.mu.Lock()
			defer e.n.mu.Unlock()
			e.n.record("b").newest = 1
			admitted <- e.n.admitOut(NodeID{Name: "b", Incarnation: 2}, 0)
		}()
		<-e.h.entered
		e.n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 3}, Up: true})
		close(e.h.release)
		if err := <-admitted; err == nil || err.Error() != "proc: b#2 is an old incarnation: a has seen b#3" {
			t.Fatalf("got %v", err)
		}
	})
}

// A link from b#3 waits to go in behind a change to b's links, its Hello
// sent, while a hears b#4 is up: then it is refused.
// Guards I04, I09.
func TestLinkRefusedWhenANewerIncarnationCameMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		e.links(t, 2)
		disconnected := make(chan struct{})
		go func() { e.n.Disconnect("b"); close(disconnected) }()
		<-e.h.entered
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "b", mdIncarnation, "3", mdVersion, strconv.Itoa(protoVersion)))
		fs := helloStream{&fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}, make(chan struct{})}
		served := make(chan error, 1)
		go func() { served <- e.n.serveLink(fs) }()
		<-fs.hello
		e.n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 4}, Up: true})
		close(e.h.release)
		<-disconnected
		select {
		case err := <-served:
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "b#3 is an old incarnation: a has seen b#4") {
				t.Fatalf("got %v", err)
			}
		case <-time.After(time.Second):
			fs.end()
			t.Fatalf("b#3's link went in: %v", e.n.Info().Links)
		}
	})
}
