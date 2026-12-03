package proc

import (
	"context"
	"errors"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// An envelope fits up to the default MaxMessageSize less a frame's
// overhead, and not a byte past it.
func TestFitsUpToTheDefaultLimit(t *testing.T) {
	n := newTestNode(t, "a")
	limit := 4<<20 - frameOverhead
	sized := func(size int) *procv1.Envelope {
		body := make([]byte, size)
		for k := size; k >= 0; k-- {
			if env := (&procv1.Envelope{Body: body[:k]}); proto.Size(env) == size {
				return env
			}
		}
		t.Fatalf("no envelope of %d bytes", size)
		return nil
	}
	if err := n.fits(sized(limit)); err != nil {
		t.Fatal(err)
	}
	if err := n.fits(sized(limit + 1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a byte over: %v", err)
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

// So does a call to a peer that ends with its ctx just as its answer is
// taken from pending.
func TestACallGivenUpLeavesRoomForItsAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		queuedLink(t, n, NodeID{Name: "b", Incarnation: 1})
		ctx, cancel := context.WithCancel(t.Context())
		called := make(chan error, 1)
		go func() {
			_, err := n.CallTo[*testpb.Pong](ctx, PID{Node: "b", Incarnation: 1, ID: 1}, &testpb.Ping{})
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

// A call delivered to a process on its way out, which is still listed but
// takes nothing more, is a dead letter answered with ErrNoProc.
func TestACallToAProcessOnItsWayOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		a, err := n.Spawn(func(p *Process[*testpb.Ping]) error { _, err := p.Receive(); return err })
		if err != nil {
			t.Fatal(err)
		}
		p := n.local(a.PID())
		p.mu.Lock()
		p.exited = true // as terminate sets it, before it unlists the process
		p.mu.Unlock()
		reply := make(chan callResult, 1)
		n.deliver(a.PID(), "", item{from: n.PID(), body: &testpb.Ping{}, ref: 1}, reply)
		select {
		case r := <-reply:
			if !errors.Is(r.err, ErrNoProc) {
				t.Fatalf("got %v", r.err)
			}
		default:
			t.Fatal("not answered")
		}
		if d := n.deadLetters.Load(); d != 1 {
			t.Fatalf("%d dead letters", d)
		}
	})
}

// deadReasons records the reasons of dead letters.
type deadReasons struct {
	NopHooks
	reasons []string
}

func (h *deadReasons) OnDeadLetter(_, _ PID, _ proto.Message, reason string) {
	h.reasons = append(h.reasons, reason)
}

// A message from a peer that does not decode is a dead letter for its type,
// whether or not its target exists.
func TestAnUndecodableMessageToNoProcessIsATypeDeadLetter(t *testing.T) {
	h := &deadReasons{}
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, Hooks: h})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	n.dispatch(nil, "b", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, FromIncarnation: 1, FromId: 1, ToIncarnation: 1, ToId: 99,
		BodyType: "no.such.Type", Body: []byte{1}})
	if len(h.reasons) != 1 || h.reasons[0] != ReasonType {
		t.Fatalf("dead letters %q", h.reasons)
	}
}

// An answer dispatch makes once the node has stopped starts no dial for it.
func TestAnAnswerOnceStoppedDialsNoOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var dialed atomic.Bool
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1, Resolver: ResolverFunc(func(context.Context, string) (string, error) {
			dialed.Store(true)
			return "", errors.New("no address")
		})})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Stop(context.Background()) }()
		n.mu.Lock()
		n.stopped = true // as Stop leaves it while its outbound links flush, before it closes the inbound ones
		n.mu.Unlock()
		down := wire(procv1.Kind_KIND_DOWN, PID{Node: "a", Incarnation: 1, ID: 1}, PID{Node: "b", Incarnation: 1, ID: 1}, "")
		if err := n.routeOrCut("b", down, nil, true); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if dialed.Load() {
			t.Fatal("dialed b")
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
		out, in := n.out["z"], n.in["z"]
		n.mu.RUnlock()
		if out != nil || in != nil {
			t.Fatal("links left")
		}
		if err := <-served; err != nil {
			t.Fatalf("the inbound link: %v", err)
		}
	})
}

// A reply names its caller, and of the replier only the incarnation, which
// the PID of the process its call's watch was placed on takes.
func TestAReplyCarriesTheRepliersIncarnationAlone(t *testing.T) {
	n := newTestNode(t, "a")
	env, err := n.replyEnv(PID{Node: "a", Incarnation: 1, ID: 5}, PID{Node: "b", Incarnation: 2, ID: 6}, 7, nil, procv1.Status_STATUS_OK, "")
	if err != nil {
		t.Fatal(err)
	}
	want := &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, FromIncarnation: 1, ToIncarnation: 2, ToId: 6, Ref: 7, Status: procv1.Status_STATUS_OK}
	if !proto.Equal(env, want) {
		t.Fatalf("reply %v, want %v", env, want)
	}
}

// A reply with no body fits the least MaxMessageSize, whatever its reason:
// reply falls back on one for an answer that cannot be carried.
func TestABodylessReplyFitsTheLeastMessageSize(t *testing.T) {
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, MaxMessageSize: minMessageSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	from := PID{Node: "a", Incarnation: math.MaxUint64, ID: math.MaxUint64}
	to := PID{Node: "b", Incarnation: math.MaxUint64, ID: math.MaxUint64}
	// The second grows most once made valid UTF-8: each invalid byte is three.
	for _, reason := range []string{strings.Repeat("x", 2*maxText), strings.Repeat("x\xff", maxText)} {
		if _, err := n.replyEnv(from, to, math.MaxUint64, nil, procv1.Status_STATUS_ERROR, reason); err != nil {
			t.Fatal(err)
		}
	}
}
