package proc

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Guards I28.
func TestLostStaleAndSendClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		// Links no longer registered are just closed.
		out := testOutLink(t, n, NodeID{Name: "b"})
		in := &inLink{peer: NodeID{Name: "b"}, done: make(chan struct{})}
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pendingMu.Lock()
		n.pending[5] = pc // b is not declared down for them
		n.pendingMu.Unlock()
		n.inLost(in, nil)
		if err := out.send(&outEnv{}); err != nil {
			t.Fatal(err)
		}
		out.close(io.EOF)
		if le, ok := errors.AsType[*LinkError](out.send(&outEnv{})); !ok || !le.Unsent || !errors.Is(le, ErrNoConnection) {
			t.Fatalf("send on closed: %v", le)
		}
		n.outLost(out, io.EOF)
		if len(pc.ch) != 0 {
			t.Fatal("losing links that were no longer registered failed a call to their peer")
		}
		n.mu.RLock()
		_, kept := n.peers["b"]
		n.mu.RUnlock()
		if kept {
			t.Fatal("losing links that were no longer registered made a record of their peer")
		}
		if n.Disconnect("nobody") {
			t.Fatal("disconnect unknown must be false")
		}
		// getOut after stop.
		_ = n.Stop(context.Background())
		if _, err := n.getOut(t.Context(), "b"); !errors.Is(err, ErrNodeStopped) {
			t.Fatal(err)
		}
	})
}

func TestLinkHandlerBranches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "b", mdIncarnation, "2", mdVersion, strconv.Itoa(protoVersion)))
		// Hello cannot be sent.
		fs := &fakeStream{ctx: ctx, sendErr: io.ErrClosedPipe, recv: make(chan *procv1.Frame)}
		if err := n.serveLink(fs); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("%v", err)
		}
		// Closed from this side while the peer is still sending.
		fs = &fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}
		done := make(chan error, 1)
		go func() { done <- n.serveLink(fs) }()
		time.Sleep(20 * time.Millisecond)
		if !n.Disconnect("b") {
			t.Fatal("no inbound link registered")
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		fs.end()
		// A node that has stopped refuses links.
		_ = n.Stop(context.Background())
		fs = &fakeStream{ctx: ctx, recv: make(chan *procv1.Frame)}
		if err := n.serveLink(fs); err == nil {
			t.Fatal("link after stop")
		}
	})
}

func TestRecvGoroutineStopsWhenClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "b", mdIncarnation, "2", mdVersion, strconv.Itoa(protoVersion)))
		fs := &fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}
		done := make(chan error, 1)
		go func() { done <- n.serveLink(fs) }()
		time.Sleep(20 * time.Millisecond)
		n.Disconnect("b")
		<-done //nolint:errcheck // how the link ended is not what this test checks
		// The handler is gone; an envelope arriving now finds nobody to hand it to.
		fs.recv <- &procv1.Frame{}
		fs.end()
	})
}

// A frame's messages wake each process they went to once the frame is
// dispatched, processes that waited before it came included.
func TestAFrameWakesEachProcessItQueuedTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		got := make(chan int64, 3)
		var to []PID
		for range 2 {
			addr, err := n.Spawn[*testpb.Ping](func(p *Process[*testpb.Ping]) error {
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					got <- m.Body.GetN()
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			to = append(to, addr.PID())
		}
		synctest.Wait() // both wait in Receive
		var envs []*procv1.Envelope
		var types []bodyType
		for i, pid := range []PID{to[0], to[0], to[1]} {
			env := wire(procv1.Kind_KIND_SEND, PID{Node: "b", Incarnation: 1, ID: 1}, pid, "")
			if err := encodeBody(env, &testpb.Ping{N: int64(i)}); err != nil {
				t.Fatal(err)
			}
			envs, types = append(envs, &env.Envelope), append(types, bodyTypeOf(env.typeName))
		}
		l := &inLink{peer: NodeID{Name: "b", Incarnation: 1}, done: make(chan struct{})}
		if !l.deliver(n, envs, types) {
			t.Fatal("not dispatched")
		}
		synctest.Wait()
		if len(got) != 3 {
			t.Fatalf("%d of 3 messages received", len(got))
		}
	})
}

// A frame arriving after the link closed is not dispatched.
// Guards I03.
func TestNoDispatchAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		l := &inLink{peer: NodeID{Name: "b"}, done: make(chan struct{})}
		l.close()
		if l.deliver(n, []*procv1.Envelope{{}}, nil) {
			t.Fatal("dispatched after close")
		}
	})
}

// A stream whose Send fails takes the link down. The frame it was writing
// may have gone out: its messages are dead letters and its call fails with
// the peer, as possibly handled. The rest of the batch never went: its call
// fails as unsent, whether the link was still open or had closed meanwhile.
// Guards I15.
func TestOutboundWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, closedFirst := range []bool{false, true} {
			n := newTestNode(t, "a")
			entered, release := make(chan struct{}), make(chan struct{})
			l := testOutLink(t, n, NodeID{Name: "b"})
			l.stream = &fakeClientStream{sendErr: io.ErrClosedPipe, onSend: func() {
				close(entered)
				<-release
				if closedFirst {
					l.close(io.EOF)
				}
			}}
			n.mu.Lock()
			n.record("b").out = l
			n.mu.Unlock()
			written, unwritten := &pendingCall{node: "b", ch: make(chan callResult, 1)}, &pendingCall{node: "b", ch: make(chan callResult, 1)}
			n.pendingMu.Lock()
			n.pending[9], n.pending[10] = written, unwritten
			n.pendingMu.Unlock()
			// The first call fills a frame on its own, so the second waits for
			// the next.
			_ = l.send(&outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_CALL, Ref: 9, Body: make([]byte, 2*maxFrame)}})
			_ = l.send(&outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_CALL, Ref: 10}})
			go l.writeLoop()
			<-entered
			if q := l.info().Queued; q != 2 {
				t.Fatalf("queued while writing: %d", q)
			}
			close(release)
			<-l.done
			le, ok := errors.AsType[*LinkError]((<-unwritten.ch).err)
			if !ok || !le.Unsent {
				t.Fatalf("closed first %v: the call never written: %v", closedFirst, le)
			}
			if n.deadLetters.Load() != 2 {
				t.Fatalf("dead letters %d", n.deadLetters.Load())
			}
			if !closedFirst {
				le, ok := errors.AsType[*LinkError]((<-written.ch).err)
				if !ok || le.Unsent {
					t.Fatalf("the call being written: %v", le)
				}
				n.mu.Lock()
				still := n.known("b").out != nil
				n.mu.Unlock()
				if still {
					t.Fatal("link still registered")
				}
			}
			// finish on a link that is already gone returns at once.
			l.shutdown()
			l.finish(t.Context())
		}
	})
}

// downErrs is a Hooks that passes on the error of each session's end.
type downErrs struct {
	errs chan error
}

// hooks are its methods, as Hooks.
func (d downErrs) hooks() Hooks { return Hooks{OnLinkDown: d.OnLinkDown} }

func (d downErrs) OnLinkDown(_ NodeID, err error) { d.errs <- err }

// A Send that fails with EOF says only that the stream has ended: the
// session ends as the reader's Recv says, not with EOF.
func TestAStreamThatEndedUnderAWriteEndsAsRecvSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := downErrs{errs: make(chan error, 2)}
		n := newTestNode(t, "a", h.hooks())
		recv := make(chan error)
		defer close(recv) // a reader left waiting would end the bubble in a panic
		l := testOutLink(t, n, NodeID{Name: "b"})
		l.stream = &fakeClientStream{sendErr: io.EOF, recv: recv}
		n.mu.Lock()
		n.record("b").out = l
		n.mu.Unlock()
		_ = l.send(&outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_SEND}})
		l.start()
		synctest.Wait()
		if len(h.errs) != 0 {
			t.Fatalf("the session ended at the write, with %v", <-h.errs)
		}
		cut := status.Error(codes.Unavailable, "cut")
		recv <- cut
		synctest.Wait()
		if len(h.errs) != 1 {
			t.Fatalf("sessions ended: %d", len(h.errs))
		}
		if err := <-h.errs; !errors.Is(err, cut) {
			t.Fatalf("the session ended with %v", err)
		}
	})
}

// finish closes its link however its waits end: at ctx, with the peer's
// stream and the writer going on, or as they end, with ctx going on.
func TestFinishArms(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		l := testOutLink(t, n, NodeID{Name: "b"})
		l.written = make(chan struct{}) // a writer that never ends
		l.q.notify <- struct{}{}        // notify already pending: the non-blocking push takes the default arm
		expired, cancel := context.WithCancel(t.Context())
		cancel()
		l.shutdown()
		l.finish(expired)
		select {
		case <-l.done:
		default:
			t.Fatal("finish left the link open at ctx")
		}
		// The peer ended the stream, or it broke: finish waits for the
		// writer, with ctx going on.
		l = testOutLink(t, n, NodeID{Name: "c"})
		l.written = make(chan struct{})
		l.close(nil)
		l.shutdown()
		finished := make(chan struct{})
		go func() { l.finish(t.Context()); close(finished) }()
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("finish returned before the writer was quiet")
		default:
		}
		close(l.written)
		<-finished
	})
}

// Guards I07.
func TestOutboundLostWhileInboundAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		out := &outLink{peer: NodeID{Name: "b"}, q: newLinkQueue(), done: make(chan struct{}),
			cancel: func() {}}
		out.once.Do(func() {})
		in := &inLink{peer: NodeID{Name: "b"}, done: make(chan struct{})}
		n.record("b").out, n.record("b").in = out, in
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pending[1] = pc
		n.outLost(out, io.EOF)
		if n.known("b").in == nil {
			t.Fatal("inbound link must survive an outbound failure")
		}
		if n.known("b").out != nil {
			t.Fatal("outbound link must be dropped")
		}
		select {
		case <-pc.ch:
			t.Fatal("pending call failed while the peer may still answer")
		default:
		}
		n.inLost(in, io.EOF)
		if r := <-pc.ch; !errors.Is(r.err, ErrNoConnection) {
			t.Fatal(r.err)
		}
	})
}

// What a closing link never wrote: its messages are dead letters, and its
// calls fail at once as unsent, so its writer, if it looks again, finds none
// of them to write. The queue depth counts what waits.
// Guards I15, I30.
func TestLostEnvelopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &hookLog{}
		n := newTestNode(t, "a", h.hooks())
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pendingMu.Lock()
		n.pending[7] = pc
		n.pendingMu.Unlock()
		l := testOutLink(t, n, NodeID{Name: "b", Incarnation: 2})
		send := wire(procv1.Kind_KIND_SEND, PID{Node: "a", Incarnation: 1, ID: 3}, PID{Node: "b", Incarnation: 2, ID: 4}, "")
		if err := encodeBody(send, &procv1.Hello{Node: "x"}); err != nil {
			t.Fatal(err)
		}
		call := wire(procv1.Kind_KIND_CALL, PID{Node: "a", Incarnation: 1, ID: 3}, PID{Node: "b"}, "stock")
		call.Ref = 7
		for _, env := range []*outEnv{send, call, wire(procv1.Kind_KIND_MONITOR, PID{}, PID{Incarnation: 2}, "")} {
			_ = l.send(env)
		}
		if q := l.info().Queued; q != 3 {
			t.Fatalf("queued %d", q)
		}

		l.close(nil)
		if left := l.q.drain(); len(left) != 0 {
			t.Fatalf("%d envelopes left to write", len(left))
		}
		if le, ok := errors.AsType[*LinkError]((<-pc.ch).err); !ok || !le.Unsent || !errors.Is(le, ErrNoConnection) {
			t.Fatalf("call: %v", le)
		}
		if got := n.deadLetters.Load(); got != 2 {
			t.Fatalf("dead letters %d", got)
		}
		if got := h.log(); len(got) == 0 || got[0] != "dead-letter <a.1.3> <b.2.4> braid.proc.v1.Hello noconnection" {
			t.Fatalf("dead letters %q", got)
		}
		// A call already ended is left alone.
		n.failCall(7, io.EOF)
	})
}

// A full link refuses messages and calls to its peer at once, as unsent;
// what the peer waits for, and what cannot be refused, is queued regardless,
// and counted. Once the writer has written, there is room again.
// Guards I16.
func TestLinkBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, MaxQueued: 2})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 2})
		type ping = procv1.Hello
		from, to := PID{Node: "a", Incarnation: 1, ID: 1}, PID{Node: "b", Incarnation: 2, ID: 1}
		peer := Addr[*ping]{pid: to}
		for range 2 {
			if err := peer.Send(t.Context(), n, &ping{}); err != nil {
				t.Fatal(err)
			}
		}
		busy := func(what string, err error) {
			t.Helper()
			le, ok := errors.AsType[*LinkError](err)
			if !ok || !le.Unsent || le.Peer != "b" || !errors.Is(err, ErrLinkBusy) || !errors.Is(err, ErrNoConnection) {
				t.Fatalf("%s to a full link: %v", what, err)
			}
		}
		busy("a send", peer.Send(t.Context(), n, &ping{}))
		_, err = peer.Call[*ping](t.Context(), n, &ping{})
		busy("a call", err)

		for _, err := range []error{
			n.reply(to, 1, answerTo{}, &ping{}, procv1.Status_STATUS_OK, "", false),
			n.down(from, watcher{pid: to}, 2, ReasonNormal, false),
			n.monitor(from, to, 3, l),
			n.demonitor(to, 3),
			n.exit(t.Context(), from, to, "killed"),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
		if q := l.info().Queued; q != 7 {
			t.Fatalf("queued %d", q)
		}

		l.stream = &fakeClientStream{}
		go l.writeLoop()
		synctest.Wait()
		if q := l.info().Queued; q != 0 {
			t.Fatalf("queued %d once written", q)
		}
		if l.enc.batch != nil {
			t.Fatal("the encoder holds what it wrote")
		}
		if err := peer.Send(t.Context(), n, &ping{}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestFrameSplitting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		env := func(body, md int) *outEnv {
			e := &outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_SEND, Body: make([]byte, body)}}
			if md > 0 {
				e.Metadata = map[string]string{"k": string(make([]byte, md))}
			}
			return e
		}
		var enc frameEncoder
		fit := func(budget int, envs ...*outEnv) (n, body int) {
			f, body := enc.frame(envs, budget)
			if got := f.GetEnvelopes(); cap(got) != len(got) {
				t.Fatalf("the frame's %d envelopes have room for %d: an append would write over the batch", len(got), cap(got))
			}
			return len(f.GetEnvelopes()), body
		}
		size := func(envs ...*outEnv) int {
			_, size := built(&frameEncoder{}, envs...)
			return size
		}
		// Small envelopes all fit; their bodies are counted.
		if n, body := fit(maxFrame, env(10, 0), env(20, 5), wire(procv1.Kind_KIND_MONITOR, PID{}, PID{}, "")); n != 3 || body != 30 {
			t.Fatalf("%d %d", n, body)
		}
		// A frame stops before it would pass its budget, metadata included.
		e := env(1000, 0)
		if n, _ := fit(size(e, e), e, e, e); n != 2 {
			t.Fatalf("split at %d", n)
		}
		if n, _ := fit(size(e)+500, e, env(10, 1000), env(10, 0)); n != 1 {
			t.Fatalf("metadata ignored, or an envelope taken past one that did not fit: %d", n)
		}
		// A body type's name is counted once, and is in a frame only with an
		// envelope that fits.
		a, b := &outEnv{typeName: "a.T"}, &outEnv{typeName: "b.Type"}
		if n, _ := fit(size(a, b, a), a, b, a, a); n != 3 {
			t.Fatalf("a type counted again: %d", n)
		}
		enc = frameEncoder{}
		f, _ := enc.frame([]*outEnv{a, b}, size(a, b)-1)
		raw, err := enc.encode(nil, f)
		if err != nil {
			t.Fatal(err)
		}
		var w procv1.Frame
		if err := proto.Unmarshal(raw, &w); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(w.GetBodyTypes(), []string{"a.T"}) || len(w.GetEnvelopes()) != 1 {
			t.Fatalf("a frame of a alone is written as %v", &w)
		}
		// A frame holds no more envelopes than the pools keep.
		if n, _ := fit(maxFrame, slices.Repeat([]*outEnv{{}}, poolEnvelopes+1)...); n != poolEnvelopes {
			t.Fatalf("a frame of %d envelopes", n)
		}
		// An envelope larger than a frame still goes, alone.
		if n, body := fit(maxFrame, env(2*maxFrame, 0), env(1, 0)); n != 1 || body != 2*maxFrame {
			t.Fatalf("%d %d", n, body)
		}
	})
}

// bufconnPeer starts a node behind an in-memory listener and returns the
// dial option that reaches it.
func bufconnPeer(t *testing.T, name string) (*Node, grpc.DialOption) {
	t.Helper()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	n, err := NewNode(Config{Admit: AdmitAll, Name: name, Resolver: StaticResolver{}, Incarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	n.Register(srv)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = n.Stop(context.Background()); srv.Stop() })
	return n, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) })
}

func TestDialSharingAndStopWhileDialing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, dial := bufconnPeer(t, "b")
		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		n, err := NewNode(Config{
			Admit: AdmitAll,
			Name:  "a", Incarnation: 1,
			Resolver: ResolverFunc(func(context.Context, string) (string, error) {
				entered <- struct{}{}
				<-release
				return "passthrough:///b", nil
			}),
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), dial}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Two concurrent sends share one dial.
		errs := make(chan error, 2)
		go func() { errs <- Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}) }()
		<-entered
		go func() { errs <- Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}) }()
		time.Sleep(20 * time.Millisecond)
		close(release)
		for range 2 {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		n.mu.RLock()
		dialed := 0
		for _, p := range n.peers {
			if p.dials != 0 {
				dialed++
			}
		}
		d := n.known("b").dials
		n.mu.RUnlock()
		if dialed != 1 || d != 1 {
			t.Fatalf("%d dials to b, of %d peers dialed", d, dialed)
		}
		// Stop while a dial is in flight: the link is discarded.
		n.Disconnect("b")
		release = make(chan struct{})
		go func() { errs <- Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}) }()
		<-entered
		// Stop waits for the dial; let it complete only once the node is stopped.
		go func() {
			for {
				n.mu.Lock()
				stopped := n.phase == phaseStopped
				n.mu.Unlock()
				if stopped {
					close(release)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}()
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestDialBadTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1,
			Resolver: StaticResolver{"b": "\x7f://not a target"},
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
			}})
		if err != nil {
			t.Fatal(err)
		}
		if err := Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, ErrNoConnection) {
			t.Fatalf("got %v", err)
		}
	})
}

// The wait doubles from a 32nd of DialBackoff to DialBackoff, jittered by up
// to a fifth; it does not overflow near the largest Duration; and an entry
// whose wait ended more than DialBackoff ago is forgotten.
func TestFailedDialBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		boom := errors.New("boom")
		// locked runs fn with n.mu held, as the node does.
		locked := func(fn func()) {
			n.mu.Lock()
			defer n.mu.Unlock()
			fn()
		}
		fail := func() (r *redial) {
			locked(func() {
				n.failedDial("b", boom, "boom", 0)
				r = n.known("b").backoff
			})
			return r
		}

		locked(func() { n.cfg.DialBackoff = 320 * time.Millisecond })
		for i, want := range []time.Duration{10, 20, 40, 80, 160, 320, 320} {
			want *= time.Millisecond
			before := time.Now()
			r := fail()
			if r.wait != want || r.at.Before(before.Add(want*4/5)) || r.at.After(time.Now().Add(want)) {
				t.Fatalf("failure %d: wait %v, at in %v; want %v", i, r.wait, time.Until(r.at), want)
			}
		}

		locked(func() {
			n.cfg.DialBackoff = math.MaxInt64
			n.record("b").backoff = nil
		})
		var r *redial
		for range 40 {
			r = fail()
		}
		if r.wait != math.MaxInt64 || !r.at.After(time.Now()) {
			t.Fatalf("wait %v, at %v", r.wait, r.at)
		}

		locked(func() {
			n.cfg.DialBackoff = time.Second
			n.record("c").backoff = &redial{at: time.Now().Add(-2 * time.Second), err: boom, why: "boom"}
		})
		for _, l := range n.Info().Links {
			if l.Peer.Name == "c" {
				t.Fatalf("stale backoff listed: %+v", l)
			}
		}
		var kept bool
		locked(func() { _, kept = n.peers["c"] })
		if kept {
			t.Fatal("stale backoff kept, or the record it left")
		}
	})
}

// errHook is a ctx whose Err runs f first: getOut asks it between its look
// for a link with no lock and its look under n.mu.
type errHook struct {
	context.Context
	f func()
}

func (c errHook) Err() error { c.f(); return nil }

// getOut looks again under n.mu: a link may have come up, or the node
// stopped, since its look with no lock. A dial then would be a second link.
// Guards I28.
func TestGetOutLooksAgainBeforeDialing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		unlink := func() { n.mu.Lock(); n.record("b").out = nil; n.mu.Unlock() }
		t.Cleanup(unlink) // before the node's Stop, which would flush the stand-in link
		l := &outLink{peer: NodeID{Name: "b"}}
		up := errHook{t.Context(), func() { n.mu.Lock(); n.record("b").out = l; n.mu.Unlock() }}
		if got, err := n.getOut(up, "b"); got != l || err != nil {
			t.Fatalf("got %p, %v", got, err)
		}
		unlink()
		t.Cleanup(func() { // before the node's Stop, which then is the first, and tears the node down
			n.mu.Lock()
			n.phase = phaseOpen
			n.mu.Unlock()
		})
		stopped := errHook{t.Context(), func() { n.mu.Lock(); n.phase = phaseStopped; n.mu.Unlock() }}
		if _, err := n.getOut(stopped, "b"); !errors.Is(err, ErrNodeStopped) {
			t.Fatalf("got %v", err)
		}
	})
}

// Stop starts every outbound link's shutdown before it waits for any: a peer
// that never ends its stream holds its own link to the end of Stop's ctx, not
// the others' flush. Here no peer ever ends its stream, and every link is
// still told to half-close at once.
func TestStopFlushesEveryLinkAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		start := time.Now()
		var mu sync.Mutex
		closedSend := map[string]time.Duration{}
		var links []*outLink
		for _, peer := range []string{"b", "c", "d"} {
			l := testOutLink(t, n, NodeID{Name: peer})
			l.stream = &fakeClientStream{onCloseSend: func() {
				mu.Lock()
				closedSend[peer] = time.Since(start)
				mu.Unlock()
			}}
			n.mu.Lock()
			n.record(peer).out = l
			n.mu.Unlock()
			links = append(links, l)
			go l.writeLoop()
		}
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		// No stream ends, so the flush runs to ctx, and Stop says so; the
		// links it closes, after it if need be.
		if err := n.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stop: %v", err)
		}
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		for _, peer := range []string{"b", "c", "d"} {
			if at, ok := closedSend[peer]; !ok || at > 150*time.Millisecond {
				t.Errorf("%s: half-closed at %v (%v)", peer, at, ok)
			}
		}
		for _, l := range links {
			select {
			case <-l.done:
			default:
				t.Errorf("%s: not closed", l.peer.Name)
			}
		}
	})
}

// A peer name that cannot travel, not printable ASCII, enters no link, and
// a dial error's text is kept as text that can.
// Guards I20.
func TestPeerTextThatCannotTravel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1, Resolver: ResolverFunc(func(context.Context, string) (string, error) {
			return "", errors.New("no address for \xff")
		})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		if _, err := n.getOut(t.Context(), "\xff"); err == nil {
			t.Fatal("dialed a name that is not UTF-8")
		}
		for _, name := range []string{"\xff", "café"} {
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, name, mdIncarnation, "2", mdVersion, strconv.Itoa(protoVersion)))
			if err := n.serveLink(&fakeStream{ctx: ctx, recv: make(chan *procv1.Frame)}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("link from %q: %v", name, err)
			}
		}
		if _, err := n.getOut(t.Context(), "b"); err == nil {
			t.Fatal("dialed what the resolver does not know")
		}
		info := n.Info()
		if len(info.Links) != 1 || !utf8.ValidString(info.Links[0].LastError) || !strings.Contains(info.Links[0].LastError, "no address for �") {
			t.Fatalf("links %+v", info.Links)
		}
	})
}

// A peer never met keeps no record once its dial has failed and nothing
// backs off from it: not when the node does not back off, nor once
// Disconnect has forgotten the backoff.
func TestARecordOfAPeerNeverMetGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		records := func() int {
			n.mu.RLock()
			defer n.mu.RUnlock()
			return len(n.peers)
		}
		send := func() {
			t.Helper()
			if err := Named[*testpb.Ping]("nowhere", "x").Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, ErrNoConnection) {
				t.Fatalf("sent to nowhere: %v", err)
			}
		}
		send()
		if r := records(); r != 1 {
			t.Fatalf("%d records while dials to nowhere back off", r)
		}
		n.Disconnect("nowhere")
		if r := records(); r != 0 {
			t.Fatalf("%d records once Disconnect forgot the backoff", r)
		}
		n.mu.Lock()
		n.cfg.DialBackoff = -1
		n.mu.Unlock()
		send()
		if r := records(); r != 0 {
			t.Fatalf("%d records after a dial that failed, with no backoff", r)
		}
	})
}
