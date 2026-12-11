package proc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// holdHooks holds the first dead letter until released, and logs the link
// events. Closing an outbound link with an envelope queued dead-letters it
// inside linksLost: after the links were taken, before the peer is declared
// down.
type holdHooks struct {
	hookLog
	once             sync.Once
	entered, release chan struct{}
}

// hooks are hookLog's, but for OnDeadLetter.
func (h *holdHooks) hooks() Hooks {
	hs := h.hookLog.hooks()
	hs.OnDeadLetter = h.OnDeadLetter
	return hs
}

func (h *holdHooks) OnDeadLetter(PID, PID, proto.Message, string) {
	h.once.Do(func() { close(h.entered); <-h.release })
}

type settleEnv struct {
	n *Node
	h *holdHooks
	p *proc
}

// newSettleEnv is node a with process 5, and a hook that holds its first
// dead letter.
func newSettleEnv(t *testing.T) settleEnv {
	t.Helper()
	h := &holdHooks{entered: make(chan struct{}), release: make(chan struct{})}
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, Hooks: []Hooks{h.hooks()}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-h.release:
		default:
			close(h.release)
		}
	})
	p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox()}
	n.mu.Lock()
	n.procs.store(5, p)
	n.mu.Unlock()
	return settleEnv{n, h, p}
}

// links gives node a an outbound link to b's incarnation inc, with one
// message queued, whose dead letter the hook holds, and an inbound one.
func (e settleEnv) links(t *testing.T, inc uint64) *inLink {
	t.Helper()
	out := testOutLink(t, e.n, NodeID{Name: "b", Incarnation: inc})
	env := wire(procv1.Kind_KIND_SEND, e.p.pid, PID{Node: "b", Incarnation: inc, ID: 9}, "")
	if err := encodeBody(env, &procv1.Hello{}); err != nil {
		t.Fatal(err)
	}
	offerUnbounded(out.q, env)
	in := &inLink{peer: NodeID{Name: "b", Incarnation: inc}, done: make(chan struct{})}
	e.n.mu.Lock()
	e.n.record("b").out, e.n.record("b").in = out, in
	e.n.mu.Unlock()
	return in
}

// stream is a new stream from b's incarnation inc, served by node a.
func (e settleEnv) stream(t *testing.T, inc string) (*fakeStream, chan error) {
	return serveStream(t, e.n, inc)
}

// serveStream serves a new stream from b's incarnation inc on n. A panic is
// recovered, as a recovery interceptor would. The stream ends with the test,
// as a real one does when its server stops.
func serveStream(t *testing.T, n *Node, inc string) (*fakeStream, chan error) {
	return serveDecoding(t, n, inc, nil)
}

// serveDecoding is serveStream, the frames it receives put in what the
// reader reads into by decode, or, if nil, as gRPC's codec does.
func serveDecoding(t *testing.T, n *Node, inc string, decode func(*procv1.Frame, proto.Message) error) (*fakeStream, chan error) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "b", mdIncarnation, inc, mdVersion, strconv.Itoa(protoVersion)))
	fs := &fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame), decode: decode}
	t.Cleanup(fs.end)
	served := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				served <- fmt.Errorf("panic: %v", r)
			}
		}()
		served <- n.serveLink(fs)
	}()
	return fs, served
}

// monitor has b's process 7 monitor process 5 over fs; the channel is closed
// once that was dispatched.
func (e settleEnv) monitor(fs *fakeStream, inc uint64) (Ref, chan struct{}) {
	mon := wire(procv1.Kind_KIND_MONITOR, PID{Node: "b", Incarnation: inc, ID: 7}, e.p.pid, "")
	mon.Ref = 42
	dispatched := make(chan struct{})
	go func() {
		fs.recv <- &procv1.Frame{Envelopes: []*procv1.Envelope{mon}}
		fs.recv <- &procv1.Frame{} // taken: the monitor was dispatched
		close(dispatched)
	}()
	return Ref{Node: "b", ID: 42}, dispatched
}

func (e settleEnv) watched(r Ref) bool {
	e.p.mu.Lock()
	defer e.p.mu.Unlock()
	_, ok := e.p.watchers[r]
	return ok
}

// A new session of b that begins while the old one is being torn down waits
// for b to be declared down: otherwise that would drop the monitors set over
// it, and b's Downs would come after its new messages.
// Guards I04.
func TestNewSessionWaitsForTheOldOnesDown(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(e settleEnv, old *inLink)
	}{
		{"Disconnect", func(e settleEnv, _ *inLink) { e.n.Disconnect("b") }},
		{"inbound link ends", func(e settleEnv, old *inLink) { e.n.inLost(old, io.EOF) }},
		{"b restarted", func(e settleEnv, _ *inLink) {
			e.n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 3}, Up: true})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newSettleEnv(t)
				old := e.links(t, 2)
				ended := make(chan struct{})
				go func() { tc.end(e, old); close(ended) }()
				<-e.h.entered
				fs, _ := e.stream(t, "3")
				r, dispatched := e.monitor(fs, 3)
				select {
				case <-dispatched:
					t.Error("the new session was dispatched while the old one was being torn down")
				case <-time.After(50 * time.Millisecond):
				}
				close(e.h.release)
				<-ended
				<-dispatched
				if !e.watched(r) {
					t.Error("declaring the old session down dropped a monitor set over the new one")
				}
			})
		})
	}
}

// Two new streams at once, waiting on the old link's teardown. The earlier
// goes in and the later replaces it; or the later goes in first, and the
// earlier, given up for it, ends the session (lastIn). The link events say
// which, in order.
// Guards I04, I05.
func TestNewStreamsSettleInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		e.links(t, 2)
		_, served1 := e.stream(t, "3")
		<-e.h.entered
		_, served2 := e.stream(t, "3")
		close(e.h.release)
		synctest.Wait()
		got := e.h.log()
		e.n.mu.Lock()
		up := e.n.known("b").in
		e.n.mu.Unlock()
		want := []string{"link-down b#2", "link-up b#3", "link-down b#3", "link-up b#3"}
		select {
		case err := <-served1:
			switch {
			case status.Code(err) == codes.Aborted:
				want = want[:3]
				if up != nil || len(served2) == 0 {
					t.Fatal("the session the earlier stream ended goes on")
				}
			case err != nil:
				t.Fatalf("the earlier stream: %v", err)
			case up == nil:
				t.Fatal("no link from b")
			}
		default:
			t.Fatal("the earlier stream was neither replaced nor refused")
		}
		if !slices.Equal(got, want) {
			t.Fatalf("link events %q, want %q", got, want)
		}
	})
}

// A frame the old link is still dispatching, whose answer cannot be routed
// back (dials to b back off), cuts that link, not the new one.
func TestOldDispatchDoesNotCutTheNewLink(t *testing.T) {
	// On real time, not in a synctest bubble: the new stream waits on the
	// old link's lock, which the held hook keeps, and a goroutine waiting on
	// a lock does not count as waiting in a bubble, whose clock would never
	// move for the polls below.
	func() {
		e := newSettleEnv(t)
		e.n.mu.Lock()
		e.n.record("b").backoff = &redial{at: time.Now().Add(time.Hour), wait: time.Second, err: errors.New("boom"), why: "boom"}
		e.n.record("b").dialing = &dialOp{done: make(chan struct{})}
		e.n.mu.Unlock()
		fs1, served1 := e.stream(t, "2")
		// A call to a process that does not exist: dispatch dead-letters it (the
		// hook holds it, under the old link's mu), then answers noproc.
		call := wire(procv1.Kind_KIND_CALL, PID{Node: "b", Incarnation: 2, ID: 7}, PID{Node: "a", Incarnation: 1, ID: 99}, "")
		call.Ref = 1
		if err := encodeBody(call, &procv1.Hello{}); err != nil {
			t.Fatal(err)
		}
		fs1.recv <- &procv1.Frame{Envelopes: []*procv1.Envelope{call}}
		<-e.h.entered
		e.n.mu.Lock()
		first := e.n.known("b").in
		e.n.mu.Unlock()
		_, served2 := e.stream(t, "2")
		for { // the new stream has taken the old link
			e.n.mu.Lock()
			cur := e.n.known("b").in
			e.n.mu.Unlock()
			if cur != first {
				break
			}
			time.Sleep(time.Millisecond)
		}
		close(e.h.release)
		<-served1 //nolint:errcheck // the old link closed: its dispatch, and any cut, are done
		var second *inLink
		for deadline := time.Now().Add(5 * time.Second); second == nil || second == first; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the new link never went in")
			}
			e.n.mu.Lock()
			second = e.n.known("b").in
			e.n.mu.Unlock()
		}
		select {
		case <-second.done:
			t.Fatalf("the new link was cut by the old one's answer: %v", <-served2)
		default:
		}
	}()
}

// A new stream from b ends the old session first: process 5's Down for b's
// process is queued before anything the new stream carries.
// Guards I21.
func TestReplacedLinkDownsFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		close(e.h.release)
		r := PID{Node: "b", Incarnation: 2, ID: 7}
		e.p.accept = func(proto.Message) bool { return true }
		e.p.mu.Lock()
		e.p.monitors = map[Ref]monitorTarget{{Node: "a", ID: 1}: {pid: r}}
		e.p.mu.Unlock()
		e.n.mu.Lock()
		e.n.record("b").in = &inLink{peer: NodeID{Name: "b", Incarnation: 2}, done: make(chan struct{})}
		e.n.mu.Unlock()
		fs, _ := e.stream(t, "2")
		send := wire(procv1.Kind_KIND_SEND, r, e.p.pid, "")
		if err := encodeBody(send, &procv1.Hello{}); err != nil {
			t.Fatal(err)
		}
		fs.recv <- &procv1.Frame{Envelopes: []*procv1.Envelope{send}}
		fs.recv <- &procv1.Frame{}
		if first, ok := e.p.mbox.tryPop(); !ok || first.down == nil {
			t.Fatalf("first item %+v", first)
		}
		if second, ok := e.p.mbox.tryPop(); !ok || second.body == nil {
			t.Fatalf("second item %+v", second)
		}
	})
}

// A dial that fails with answers queued cuts the links they answer, not a
// link that has replaced them since: b restarted, and its new session is
// owed nothing.
// Guards I12.
func TestFailedDialCutsOnlyTheLinksItAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1, Resolver: ResolverFunc(func(context.Context, string) (string, error) {
			close(entered)
			<-release
			return "", errors.New("unreachable")
		})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		fs1, served1 := serveStream(t, n, "2")
		call := wire(procv1.Kind_KIND_CALL, PID{Node: "b", Incarnation: 2, ID: 7}, PID{Node: "a", Incarnation: 1, ID: 99}, "")
		call.Ref = 1
		if err := encodeBody(call, &procv1.Hello{}); err != nil {
			t.Fatal(err)
		}
		fs1.recv <- &procv1.Frame{Envelopes: []*procv1.Envelope{call}}
		fs1.recv <- &procv1.Frame{} // dispatched: its noproc waits on a dial
		<-entered
		n.mu.Lock()
		old, d := n.known("b").in, n.known("b").dialing
		n.mu.Unlock()
		serveStream(t, n, "3") // b restarted
		<-served1              //nolint:errcheck // waited for, not judged
		var cur *inLink
		for cur == nil || cur == old {
			time.Sleep(time.Millisecond)
			n.mu.Lock()
			cur = n.known("b").in
			n.mu.Unlock()
		}
		close(release)
		<-d.done
		select {
		case <-cur.done:
			t.Fatal("the failed dial cut b's new link")
		default:
		}
	})
}

var panicUp = Hooks{OnLinkUp: func(NodeID) { panic("hook") }}

// A panic in OnLinkUp, recovered by an interceptor, leaves no change to b's
// links under way: later streams from b are not held up for ever.
func TestLinkUpPanicSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1, Resolver: StaticResolver{}, Hooks: []Hooks{panicUp}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		_, served := serveStream(t, n, "2")
		if err := <-served; err == nil {
			t.Fatal("the hook did not panic")
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if s := n.known("b").settling; s != 0 {
			t.Fatalf("b's links still settling: %d", s)
		}
	})
}
