package proc

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// frameStream is a client stream that keeps what it is asked to do: a frame
// of n envelopes, or CloseSend. onSend, if set, runs in each Send.
type frameStream struct {
	grpc.ClientStream
	onSend func()
	mu     sync.Mutex
	did    []string
}

func (s *frameStream) Send(f *procv1.Frame) error {
	s.record("frame of " + strconv.Itoa(len(f.GetEnvelopes())))
	if s.onSend != nil {
		s.onSend()
	}
	return nil
}

func (s *frameStream) Recv() (*procv1.Frame, error) { select {} }

func (s *frameStream) CloseSend() error {
	s.record("CloseSend")
	return nil
}

func (s *frameStream) record(what string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.did = append(s.did, what)
}

func (s *frameStream) done() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.did)
}

// A frame takes envelopes while it fits its budget, encoded; a message
// must fit MaxMessageSize with 48 bytes of room, what the wire may add.
func TestFramesFitTheirBudget(t *testing.T) {
	env := sized(t, 100)
	var e frameEncoder
	two, err := e.size(&procv1.Frame{Envelopes: []*procv1.Envelope{env, env}})
	if err != nil {
		t.Fatal(err)
	}
	for budget, want := range map[int]int{two: 2, two - 1: 1} {
		if f, _, _ := e.frame([]*procv1.Envelope{env, env}, budget); len(f.GetEnvelopes()) != want {
			t.Fatalf("a budget of %d takes %d envelopes of 100 bytes, want %d", budget, len(f.GetEnvelopes()), want)
		}
	}
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, MaxMessageSize: minMessageSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	if err := n.fits(sized(t, minMessageSize-48)); err != nil {
		t.Fatal(err)
	}
	if err := n.fits(sized(t, minMessageSize-47)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("one byte more: %v", err)
	}
}

// The writer packs what is queued into frames of up to a MiB.
func TestFramesAreUpToAMiB(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testOutLink(t, newTestNode(t, "a"), NodeID{Name: "b"})
		s := &frameStream{}
		l.stream = s
		for range 3 {
			offerUnbounded(l.q, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, Body: make([]byte, 400<<10)})
		}
		go l.writeLoop()
		synctest.Wait()
		l.close(nil)
		if did := s.done(); !slices.Equal(did, []string{"frame of 2", "frame of 1"}) {
			t.Fatalf("wrote %q", did)
		}
	})
}

// A frame the writer cannot write, as one with text that is not UTF-8,
// never leaves, and takes its link down: its calls fail at once as unsent,
// and the call behind it once the link closes, all with why. The frame
// ends with the envelope that cannot be written: the queue lets go of it.
func TestAFrameThatCannotBeWrittenIsUnsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		l := testOutLink(t, n, NodeID{Name: "b"})
		s := &frameStream{}
		l.stream = s
		n.mu.Lock()
		n.setOut(n.record("b"), "b", l)
		n.mu.Unlock()
		// The call to a name that is not UTF-8 ends the first frame, the
		// call before it in it: the last call is the next frame's.
		calls := map[uint64]*pendingCall{}
		for _, env := range []*procv1.Envelope{
			{Ref: 9, Body: make([]byte, 2)}, {Ref: 11, ToName: "\xff", Body: make([]byte, 3)}, {Ref: 10, Body: make([]byte, 5)},
		} {
			env.Kind = procv1.Kind_KIND_CALL
			calls[env.GetRef()] = &pendingCall{node: "b", ch: make(chan callResult, 1)}
			n.pendingMu.Lock()
			n.pending[env.GetRef()] = calls[env.GetRef()]
			n.pendingMu.Unlock()
			_ = l.send(env)
		}
		go l.writeLoop()
		<-l.done
		for ref, pc := range calls {
			if le, ok := errors.AsType[*LinkError]((<-pc.ch).err); !ok || !le.Unsent || !errors.Is(le, errNotUTF8) {
				t.Errorf("call %d: %v", ref, le)
			}
		}
		if q, b := l.q.holding(); q != 1 || b != 5 {
			t.Errorf("still holds %d envelopes of %d bytes", q, b)
		}
		if did := s.done(); len(did) != 0 {
			t.Errorf("wrote %q", did)
		}
	})
}

// A writer told to close writes what was queued while it wrote its last
// frame before it half-closes.
func TestCloseSendWaitsForWhatCameDuringTheLastWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := testOutLink(t, newTestNode(t, "a"), NodeID{Name: "b"})
		s := &frameStream{}
		s.onSend = sync.OnceFunc(func() { offerUnbounded(l.q, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND}) })
		l.stream = s
		offerUnbounded(l.q, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND})
		l.shutdown()
		go l.writeLoop()
		synctest.Wait()
		l.close(nil)
		if did := s.done(); !slices.Equal(did, []string{"frame of 1", "frame of 1", "CloseSend"}) {
			t.Fatalf("wrote %q", did)
		}
	})
}

// A frame handed to the stream keeps its envelopes after Send returns, as
// gRPC requires of a message it may read later: the writer's next batch
// does not reuse its slice.
// Guards I33.
func TestAWrittenFrameKeepsItsEnvelopes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := queuedLink(t, newTestNode(t, "a"), NodeID{Name: "b", Incarnation: 1})
		frames := make(chan *procv1.Frame, 2)
		l.stream = recordingClientStream{frames: frames}
		go l.writeLoop()
		first, second := sized(t, 64), sized(t, 64)
		_ = l.send(first)
		f := <-frames
		_ = l.send(second)
		<-frames
		if got := f.GetEnvelopes(); len(got) != 1 || got[0] != first {
			t.Fatalf("the first frame holds %v after the second was written", got)
		}
	})
}

// What a link failed to write is judged envelope by envelope: a call behind
// a monitor fails too.
func TestLostFailsACallBehindAMonitor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
		n.pendingMu.Lock()
		n.pending[7] = pc
		n.pendingMu.Unlock()
		call := wire(procv1.Kind_KIND_CALL, PID{Node: "a", Incarnation: 1, ID: 3}, PID{Node: "b", Incarnation: 2, ID: 4}, "")
		call.Ref = 7
		n.lost("b", []*procv1.Envelope{wire(procv1.Kind_KIND_MONITOR, PID{}, PID{}, ""), call}, ErrNoConnection)
		select {
		case r := <-pc.ch:
			if le, ok := errors.AsType[*LinkError](r.err); !ok || !le.Unsent {
				t.Fatalf("the call failed with %v", r.err)
			}
		default:
			t.Fatal("the call behind the monitor did not fail")
		}
	})
}

// Once its link is closed, the goroutine reading the stream reads no more:
// it takes the frame its Recv was waiting for, which it does not dispatch,
// and no other.
func TestTheReaderStopsOnceItsLinkIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		fs, served := serveStream(t, n, "2")
		synctest.Wait()
		n.Disconnect("b")
		if err := <-served; err != nil {
			t.Fatal(err)
		}
		send := wire(procv1.Kind_KIND_SEND, PID{Node: "b", Incarnation: 2, ID: 7}, PID{Node: "a", Incarnation: 1, ID: 99}, "")
		if err := encodeBody(send, &procv1.Hello{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case fs.recv <- &procv1.Frame{Envelopes: []*procv1.Envelope{send}}:
		default:
			t.Fatal("the reader was not in Recv when its link closed")
		}
		synctest.Wait()
		if dead := n.Info().DeadLetters; dead != 0 {
			t.Fatalf("a frame read once the link closed was dispatched: %d dead letters", dead)
		}
		select {
		case fs.recv <- &procv1.Frame{}:
			t.Fatal("the reader read on once its link was closed")
		default:
		}
	})
}

// An envelope to a peer holds metadata of its own: a map the application
// changes once Send or Call has returned, the ctx's or the one OnSend
// returned, leaves a frame already written as it was.
// Guards I33.
func TestAWrittenFrameKeepsItsMetadata(t *testing.T) {
	for _, via := range []string{"send", "call", "hook"} {
		t.Run(via, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				md := Metadata{"k": "first"}
				var hooks []Hooks
				ctx := WithMetadata(t.Context(), md)
				if via == "hook" {
					// OnSend returns a map of its own, which the test changes later.
					onSend := func(SendInfo, Metadata) (Metadata, Done) { return md, nil }
					hooks, ctx = []Hooks{{OnSend: onSend}}, t.Context()
				}
				l := queuedLink(t, newTestNode(t, "a", hooks...), NodeID{Name: "b", Incarnation: 1})
				frames := make(chan *procv1.Frame, 1)
				l.stream = recordingClientStream{frames: frames}
				go l.writeLoop()
				to := AddrOf[*procv1.Hello](PID{Node: "b", Incarnation: 1, ID: 1})
				if via == "call" {
					go func() { _, _ = to.Call[*procv1.Hello](ctx, l.node, &procv1.Hello{}) }()
				} else if err := to.Send(ctx, l.node, &procv1.Hello{}); err != nil {
					t.Fatal(err)
				}
				f := <-frames
				md["k"] = "second"
				if got := f.GetEnvelopes()[0].GetMetadata()["k"]; got != "first" {
					t.Fatalf("the written frame's metadata says %q", got)
				}
			})
		})
	}
}
