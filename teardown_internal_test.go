package proc

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// bufconnPair is nodes a and b, each behind an in-memory listener and
// dialing the other there; hooks, if any, are a's, and dialing, if any, runs
// as a connects to b. b runs "echo", which answers every call with a Ping.
func bufconnPair(t *testing.T, hooks Hooks, dialing func()) (a, b *Node) {
	t.Helper()
	lns := map[string]*bufconn.Listener{"a": bufconn.Listen(1 << 20), "b": bufconn.Listen(1 << 20)}
	node := func(name string, hooks Hooks) *Node {
		dial := grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			if name == "a" && dialing != nil {
				dialing()
			}
			return lns[addr].DialContext(ctx)
		})
		n, err := NewNode(Config{
			Admit: AdmitAll,
			Name:  name, Incarnation: 1, Hooks: []Hooks{hooks},
			Resolver: StaticResolver{"a": "passthrough:///a", "b": "passthrough:///b"},
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), dial}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		n.Register(srv)
		go func() { _ = srv.Serve(lns[name]) }()
		t.Cleanup(func() { _ = n.Stop(context.Background()); srv.Stop() })
		return n
	}
	a, b = node("a", hooks), node("b", Hooks{})
	if _, err := b.Spawn[*testpb.Ping](func(p *Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(&testpb.Ping{}, nil)
		}
	}, WithName("echo")); err != nil {
		t.Fatal(err)
	}
	return a, b
}

var echo = Named[*testpb.Ping]("b", "echo")

// lateSessionEnd starts a session between a and b, then ends it on a in two
// steps, as Disconnect does: the links are taken, and act runs while the end
// is under way, its calls not yet failed nor its monitors fired; then the
// end is carried out.
func lateSessionEnd(t *testing.T, a *Node, act func()) {
	t.Helper()
	if _, err := echo.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{}); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	a.mu.Lock()
	out, in := a.takeLinks("b")
	a.mu.Unlock()
	act()
	synctest.Wait()
	a.linksLost(out, in, errDisconnected)
	synctest.Wait()
}

// A call made while a session's end is under way goes on the next session's
// link, which comes up only once that end is carried out: the end does not
// fail it.
// Guards I04, I10.
func TestALateSessionEndSparesTheNextSessionsCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, _ := bufconnPair(t, Hooks{}, nil)
		errs := make(chan error, 1)
		lateSessionEnd(t, a, func() {
			go func() {
				_, err := echo.Call[*testpb.Ping](context.Background(), a, &testpb.Ping{})
				errs <- err
			}()
		})
		if err := <-errs; err != nil {
			t.Fatalf("the call failed with the session before it: %v", err)
		}
	})
}

// The same holds for a monitor: the end of a session it never went on does
// not fire it.
// Guards I04, I10.
func TestALateSessionEndSparesTheNextSessionsMonitor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, _ := bufconnPair(t, Hooks{}, nil)
		downs := make(chan *Down, 1)
		lateSessionEnd(t, a, func() {
			if _, err := a.Spawn[*testpb.Ping](func(p *Process[*testpb.Ping]) error {
				p.Monitor(echo)
				m, err := p.ReceiveTimeout(time.Minute)
				if err == nil {
					downs <- m.Down
				}
				close(downs)
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
		if d := <-downs; d != nil {
			t.Fatalf("the monitor fired with the session before it: %+v", d)
		}
	})
}

// A call that joins a dial begun before a session ended, whose link the end
// makes stale, is dialed again for: the session was not its.
// Guards I08, I10.
func TestACallJoiningAStaleDialIsDialedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var gated atomic.Bool
		a, b := bufconnPair(t, Hooks{}, func() {
			if gated.Load() {
				<-gate
			}
		})
		// A session in which only b sent: a has only b's link.
		if err := Named[*testpb.Ping]("a", "nobody").Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		gated.Store(true)
		go func() { _ = echo.Send(context.Background(), a, &testpb.Ping{}) }()
		synctest.Wait() // the dial has counted the session as current, and waits at the gate
		a.mu.Lock()
		out, in := a.takeLinks("b")
		a.mu.Unlock()
		errs := make(chan error, 1)
		go func() {
			_, err := echo.Call[*testpb.Ping](context.Background(), a, &testpb.Ping{})
			errs <- err
		}()
		synctest.Wait() // the call waits for the dial
		gated.Store(false)
		close(gate)
		synctest.Wait()
		a.linksLost(out, in, errDisconnected)
		if err := <-errs; err != nil {
			t.Fatalf("the call failed with the dial it joined: %v", err)
		}
	})
}

// A Link made from another goroutine, whose process exits while the link
// to the target's node is dialed, places nothing: the target has no
// watcher once the dial is done.
// Guards I31.
func TestALinkWhoseProcessExitedDuringTheDialPlacesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		a, b := bufconnPair(t, Hooks{}, func() { <-gate })
		release := make(chan struct{})
		procs := make(chan *Process[*testpb.Ping], 1)
		if _, err := a.Spawn(func(p *Process[*testpb.Ping]) error {
			procs <- p
			<-release
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		p := <-procs
		linked := make(chan struct{})
		go func() { p.Link(echo); close(linked) }()
		synctest.Wait() // the Link waits for the dial, at the gate
		close(release)
		synctest.Wait() // the process has exited
		close(gate)
		<-linked
		synctest.Wait()
		pid, _ := b.Whereis("echo")
		if info, _ := b.Process(pid); info.Watchers != 0 {
			t.Fatalf("the target has %d watchers", info.Watchers)
		}
	})
}

// cutLinks are an inbound link from b that a request came by, and the one
// that has replaced it since, b's inbound link now.
func cutLinks(n *Node) (old, replaced *inLink) {
	peer := NodeID{Name: "b", Incarnation: 1}
	old = &inLink{peer: peer, done: make(chan struct{})}
	replaced = &inLink{peer: peer, done: make(chan struct{})}
	n.mu.Lock()
	n.record("b").in = replaced
	n.mu.Unlock()
	return old, replaced
}

// An answer dispatch makes itself, queued on a dial that then fails, cuts
// the link its request came by, not the one that has replaced it.
// Guards I13.
func TestADispatchedAnswerCutsOnlyTheLinkItCameBy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a") // its Resolver knows no b: the dial fails
		old, replaced := cutLinks(n)
		env := wire(procv1.Kind_KIND_CALL, PID{Node: "b", Incarnation: 1, ID: 1}, PID{Node: "a", Incarnation: 1, ID: 99}, "")
		env.Ref = 1
		n.dispatch(old, NodeID{Name: "b", Incarnation: 1}, nil, &env.Envelope, bodyTypeOf(env.typeName), nil) // no such process: the answer goes on a dial
		synctest.Wait()
		select {
		case <-old.done:
		default:
			t.Fatal("the link the call came by was not cut")
		}
		select {
		case <-replaced.done:
			t.Fatalf("the answer cut the new session's link: %v", replaced.why)
		default:
		}
		n.mu.Lock()
		n.record("b").in = nil
		n.mu.Unlock()
	})
}

// A Down that cannot go back cuts the link its watch came by.
// Guards I13.
func TestADownCutsOnlyTheLinkItsWatchCameBy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		addr, err := n.Spawn[*testpb.Ping](func(p *Process[*testpb.Ping]) error {
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		old, replaced := cutLinks(n)
		env := wire(procv1.Kind_KIND_MONITOR, PID{Node: "b", Incarnation: 1, ID: 1}, addr.PID(), "")
		env.Ref = 1
		n.dispatch(old, NodeID{Name: "b", Incarnation: 1}, nil, &env.Envelope, bodyTypeOf(env.typeName), nil)
		n.mu.Lock()
		n.record("b").backoff = &redial{at: time.Now().Add(time.Hour), err: errors.New("unreachable")}
		n.mu.Unlock()
		if err := n.Exit(t.Context(), addr.PID(), "killed"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-replaced.done:
			t.Fatalf("the Down cut the new session's link: %v", replaced.why)
		default:
		}
		select {
		case <-old.done:
		default:
			t.Fatal("the link the watch came by was not cut")
		}
		n.mu.Lock()
		n.record("b").in = nil
		n.mu.Unlock()
	})
}

// A watch whose dial fails cuts the peer's link current then, which came in
// during the dial: the session the watch would have gone on, as one that
// waits out a session's end goes on the next.
// Guards I38.
func TestAWatchCutsTheLinkCurrentAsItsDialFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n *Node
		var replaced *inLink
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1,
			Resolver: ResolverFunc(func(context.Context, string) (string, error) {
				n.mu.Lock()
				n.record("b").in = replaced // the session ends and a new one comes in
				n.mu.Unlock()
				return "", errors.New("no route to b")
			})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		old, replaced := cutLinks(n)
		n.mu.Lock()
		n.record("b").in = old
		n.mu.Unlock()
		downs := make(chan Down, 1)
		if _, err := n.Spawn(func(p *Process[proto.Message]) error {
			p.Monitor(PID{Node: "b", Incarnation: 1, ID: 1})
			m, err := p.Receive()
			if err != nil {
				return err
			}
			downs <- *m.Down
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if d := <-downs; d.Reason != ReasonNoConnection {
			t.Fatalf("down: %+v", d)
		}
		select {
		case <-old.done:
			t.Fatalf("the watch cut the ended session's link: %v", old.why)
		default:
		}
		select {
		case <-replaced.done:
		default:
			t.Fatal("the link current as the dial failed was not cut")
		}
		n.mu.Lock()
		n.record("b").in = nil
		n.mu.Unlock()
	})
}

// An answer that cannot go back cuts the link its call came by, not one that
// has replaced it since: the new session is owed nothing.
// Guards I13.
func TestAnAnswerCutsOnlyTheLinkItsCallCameBy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		msgs := make(chan Msg[*testpb.Ping], 1)
		addr, err := n.Spawn[*testpb.Ping](func(p *Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			msgs <- m
			<-p.Context().Done()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		peer := NodeID{Name: "b", Incarnation: 1}
		old := &inLink{peer: peer, done: make(chan struct{})}
		env := wire(procv1.Kind_KIND_CALL, PID{Node: "b", Incarnation: 1, ID: 1}, addr.PID(), "")
		env.Ref = 1
		if err := encodeBody(env, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		n.dispatch(old, NodeID{Name: "b", Incarnation: 1}, nil, &env.Envelope, bodyTypeOf(env.typeName), nil)
		m := <-msgs

		// The session ends, and a new one comes in, while the call waits;
		// the peer cannot be dialed for the answer.
		old.close()
		replaced := &inLink{peer: peer, done: make(chan struct{})}
		n.mu.Lock()
		n.record("b").in = replaced
		n.record("b").backoff = &redial{at: time.Now().Add(time.Hour), err: errors.New("unreachable")}
		n.mu.Unlock()
		if err := m.Reply(&testpb.Ping{}, nil); !errors.Is(err, ErrNoConnection) {
			t.Fatalf("the answer went: %v", err)
		}
		select {
		case <-replaced.done:
			t.Fatalf("the answer cut the new session's link: %v", replaced.why)
		default:
		}
		n.mu.Lock()
		n.record("b").in = nil
		n.mu.Unlock()
	})
}

// gatedHooks records link events, and holds OnLinkUp until it is let go.
type gatedHooks struct {
	mu     sync.Mutex
	events []string
	gate   chan struct{}
}

// hooks are its methods, as Hooks.
func (h *gatedHooks) hooks() Hooks { return Hooks{OnLinkUp: h.OnLinkUp, OnLinkDown: h.OnLinkDown} }

func (h *gatedHooks) OnLinkUp(peer NodeID) {
	<-h.gate
	h.mu.Lock()
	h.events = append(h.events, "up "+peer.Name)
	h.mu.Unlock()
}

func (h *gatedHooks) OnLinkDown(peer NodeID, _ error) {
	h.mu.Lock()
	h.events = append(h.events, "down "+peer.Name)
	h.mu.Unlock()
}

func (h *gatedHooks) seen() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.events)
}

// Stop waits for a dial that has installed its link and is announcing it:
// no hook runs after Stop has returned.
func TestStopWaitsForADialAnnouncingItsLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &gatedHooks{gate: make(chan struct{})}
		a, _ := bufconnPair(t, h.hooks(), nil)
		go func() { _ = echo.Send(context.Background(), a, &testpb.Ping{}) }()
		synctest.Wait() // the dial's OnLinkUp waits on the gate
		stopped := make(chan struct{})
		go func() { _ = a.Stop(context.Background()); close(stopped) }()
		synctest.Wait()
		select {
		case <-stopped:
			t.Fatal("Stop returned while a dial ran OnLinkUp")
		default:
		}
		close(h.gate)
		<-stopped
	})
}

// Stop's ctx bounds its wait for a link-up being announced, as its others.
func TestStopGivesUpOnALinkUpWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &gatedHooks{gate: make(chan struct{})}
		a, _ := bufconnPair(t, h.hooks(), nil)
		go func() { _ = echo.Send(context.Background(), a, &testpb.Ping{}) }()
		synctest.Wait() // the dial's OnLinkUp waits on the gate
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := a.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop: %v", err)
		}
		close(h.gate)
	})
}

// A session's end is announced after its start, even when the session ends
// while its start is still being announced.
// Guards I11.
func TestLinkDownFollowsItsLinkUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &gatedHooks{gate: make(chan struct{})}
		a, _ := bufconnPair(t, h.hooks(), nil)
		go func() { _ = echo.Send(context.Background(), a, &testpb.Ping{}) }()
		synctest.Wait() // the dial's OnLinkUp waits on the gate
		go a.Disconnect("b")
		synctest.Wait()
		close(h.gate)
		synctest.Wait()
		if got := h.seen(); len(got) < 2 || !slices.Equal(got[:2], []string{"up b", "down b"}) {
			t.Fatalf("link events %v", got)
		}
	})
}

// Link events come once per session, whichever way its links go: a call
// and its answer bring up a link each way, and the session one link-up.
func TestLinkEventsComeOncePerSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &gatedHooks{gate: make(chan struct{})}
		close(h.gate)
		a, _ := bufconnPair(t, h.hooks(), nil)
		if _, err := echo.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		a.Disconnect("b")
		synctest.Wait()
		if got := h.seen(); !slices.Equal(got, []string{"up b", "down b"}) {
			t.Fatalf("link events %v", got)
		}
	})
}

// A call whose link closed after getOut returned it, as Stop closes a link
// under a call on its way, fails as unsent and leaves nothing pending.
func TestACallOnALinkClosedUnderItFails(t *testing.T) {
	n := newTestNode(t, "a")
	l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 1})
	l.q.close()
	r := n.callRemote(t.Context(), n.PID(), PID{Node: "b", Incarnation: 1, ID: 1}, "", &testpb.Ping{}, nil)
	if le, ok := errors.AsType[*LinkError](r.err); !ok || !le.Unsent || !errors.Is(r.err, ErrNoConnection) {
		t.Fatalf("got %v", r.err)
	}
	n.pendingMu.Lock()
	defer n.pendingMu.Unlock()
	if len(n.pending) != 0 {
		t.Fatalf("%d calls left pending", len(n.pending))
	}
}

// Stop fails the calls waiting on peers, and lets pendingMu go: a call that
// took its link before Stop, and goes on to wait once Stop failed the
// calls, takes it after.
func TestStopFailsPendingCallsAndLetsGo(t *testing.T) {
	n := newTestNode(t, "a")
	pc := &pendingCall{node: "b", ch: make(chan callResult, 1)}
	n.pendingMu.Lock()
	n.pending[1] = pc
	n.pendingMu.Unlock()
	if err := n.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r := <-pc.ch; !errors.Is(r.err, ErrNodeStopped) {
		t.Fatalf("the call got %v", r.err)
	}
	if !n.pendingMu.TryLock() {
		t.Fatal("Stop left pendingMu locked")
	}
	n.pendingMu.Unlock()
}

// A call still queued on a link when a Stop that its ctx cut short closes
// it fails as unsent, as after any Stop: the link's close answers it before
// the calls still waiting fail as possibly handled.
func TestACutStopFailsAQueuedCallAsUnsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		release := make(chan struct{})
		defer close(release)
		if _, err := n.Spawn(func(*Process[*testpb.Ping]) error { <-release; return nil }); err != nil {
			t.Fatal(err)
		}
		l := testOutLink(t, n, NodeID{Name: "b", Incarnation: 1}) // no writer: the call stays queued
		n.mu.Lock()
		n.record("b").out = l
		n.mu.Unlock()
		called := make(chan error, 1)
		go func() {
			_, err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Call[*testpb.Ping](context.Background(), n, &testpb.Ping{})
			called <- err
		}()
		synctest.Wait()
		cut, cancel := context.WithCancel(t.Context())
		cancel()
		if err := n.Stop(cut); !errors.Is(err, context.Canceled) {
			t.Fatalf("Stop: %v", err)
		}
		err := <-called
		if le, ok := errors.AsType[*LinkError](err); !ok || !le.Unsent {
			t.Fatalf("the queued call: %v", err)
		}
	})
}

// A call queued on an outbound link whose close a hook holds, when Stop
// begins, fails as unsent once the close goes on: Stop fails the calls
// still waiting only after it.
// Guards I11.
func TestStopLeavesATeardownsQueuedCallUnsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &heldHooks{dead: newHold()}
		n := newTestNode(t, "a", h.hooks())
		peer := NodeID{Name: "b", Incarnation: 1}
		l := testOutLink(t, n, peer) // no writer: what it is sent stays queued
		n.mu.Lock()
		n.record("b").out, n.record("b").in = l, &inLink{peer: peer, done: make(chan struct{})}
		n.mu.Unlock()
		to := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1})
		if err := to.Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		called := make(chan error, 1)
		go func() {
			_, err := to.Call[*testpb.Ping](context.Background(), n, &testpb.Ping{})
			called <- err
		}()
		synctest.Wait()                      // the call is queued behind the message
		go n.outLost(l, errors.New("reset")) // as its reader does: the message's dead letter is held
		if stopsAfter(t, n, h.dead) {
			t.Fatal("Stop returned while a lost link ran OnDeadLetter")
		}
		err := <-called
		if le, ok := errors.AsType[*LinkError](err); !ok || !le.Unsent {
			t.Fatalf("the queued call: %v", err)
		}
	})
}

// hold holds every goroutine that reaches it until open is closed; entered
// is closed once the first is in.
type hold struct {
	once          sync.Once
	entered, open chan struct{}
}

func newHold() *hold { return &hold{entered: make(chan struct{}), open: make(chan struct{})} }

func (h *hold) pass() {
	if h != nil {
		h.once.Do(func() { close(h.entered); <-h.open })
	}
}

// heldHooks holds the first OnLinkDown and the first OnDeadLetter, each at
// its hold, if set.
type heldHooks struct {
	down, dead *hold
}

// hooks are its methods, as Hooks.
func (h *heldHooks) hooks() Hooks {
	return Hooks{OnLinkDown: h.OnLinkDown, OnDeadLetter: h.OnDeadLetter}
}

func (h *heldHooks) OnLinkDown(NodeID, error)                         { h.down.pass() }
func (h *heldHooks) OnDeadLetter(_, _ PID, _ proto.Message, _ string) { h.dead.pass() }

// stopping starts n's Stop, and returns a func that reports, once h is
// entered and every goroutine waits, whether Stop has returned; it lets h
// go and waits for Stop, which must return nil.
func stopping(t *testing.T, n *Node, h *hold) (returned func() bool) {
	var err error
	stopped := make(chan struct{})
	go func() { err = n.Stop(context.Background()); close(stopped) }()
	return func() bool {
		t.Helper()
		<-h.entered
		synctest.Wait()
		early := false
		select {
		case <-stopped:
			early = true
		default:
		}
		close(h.open)
		<-stopped
		if err != nil {
			t.Fatal(err)
		}
		return early
	}
}

// stopsAfter starts n's Stop once h is entered, and reports whether it
// returned before h was let go.
func stopsAfter(t *testing.T, n *Node, h *hold) bool {
	t.Helper()
	<-h.entered
	return stopping(t, n, h)()
}

// Stop waits for the end of a session that a link's own goroutine was
// carrying out when it began: its OnLinkDown runs before Stop returns.
// Guards I11.
func TestStopWaitsForASessionEndUnderWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &heldHooks{down: newHold()}
		a, b := bufconnPair(t, h.hooks(), nil)
		if _, err := echo.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{}); err != nil { // a link each way
			t.Fatal(err)
		}
		b.Disconnect("a") // a sees its links from and to b end, on their goroutines
		if stopsAfter(t, a, h.down) {
			t.Fatal("Stop returned while a session's end ran OnLinkDown")
		}
	})
}

// Stop waits for an outbound link that broke, with the inbound one still
// up, to be closed: its unsent messages' dead letters come before Stop
// returns.
// Guards I11.
func TestStopWaitsForALostLinksDeadLetters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &heldHooks{dead: newHold()}
		n := newTestNode(t, "a", h.hooks())
		peer := NodeID{Name: "b", Incarnation: 1}
		l := testOutLink(t, n, peer)
		n.mu.Lock()
		n.record("b").out, n.record("b").in = l, &inLink{peer: peer, done: make(chan struct{})}
		n.mu.Unlock()
		if err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		go n.outLost(l, errors.New("reset")) // as its reader does
		if stopsAfter(t, n, h.dead) {
			t.Fatal("Stop returned while a lost link ran OnDeadLetter")
		}
	})
}

// Stop's ctx bounds its close of an outbound link: the close runs
// OnDeadLetter for what the link still holds, which Stop leaves running once
// its ctx is done, and a later Stop waits for.
// Guards I11.
func TestStopLeavesALinksCloseToItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &heldHooks{dead: newHold()}
		n := newTestNode(t, "a", h.hooks())
		l := testOutLink(t, n, NodeID{Name: "b", Incarnation: 1}) // no writer: what it is sent stays queued
		n.mu.Lock()
		n.record("b").out = l
		n.mu.Unlock()
		if err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stopped := make(chan error, 1)
		go func() { stopped <- n.Stop(ctx) }()
		<-h.dead.entered
		time.Sleep(time.Minute)
		synctest.Wait()
		select {
		case err := <-stopped:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Stop: %v", err)
			}
		default:
			close(h.dead.open)
			t.Fatal("Stop outlived its ctx while closing a link ran OnDeadLetter")
		}
		if stopping(t, n, h.dead)() {
			t.Fatal("a later Stop returned while closing a link ran OnDeadLetter")
		}
	})
}

// cancelledStream is a link's client stream whose Send waits until the
// link cancels it, as a real one's does once its link closes, and then
// fails; Recv returns what recv is sent, or fails once cancelled.
type cancelledStream struct {
	grpc.ClientStream
	cancelled chan struct{}
	recv      chan error
}

func (s *cancelledStream) Send(*procv1.Frame) error {
	<-s.cancelled
	return errors.New("cancelled")
}

func (s *cancelledStream) Recv() (*procv1.Hello, error) {
	select {
	case err := <-s.recv:
		return nil, err
	case <-s.cancelled:
		return nil, errors.New("cancelled")
	}
}

func (*cancelledStream) CloseSend() error { return nil }

// Stop waits for a link's writer, caught in Send as the link closed, to
// report what it could not write: its dead letters come before Stop
// returns, whoever closed the link: Stop, the link's reader, which saw it
// break, or Disconnect, which itself does not wait for it. Stop's ctx
// bounds that wait, as its others, and a later Stop waits for that writer
// in turn.
// Guards I11.
func TestStopWaitsForAWritersDeadLetters(t *testing.T) {
	for _, closer := range []string{"stop", "stop cut short", "reader", "disconnect"} {
		t.Run(closer, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &heldHooks{dead: newHold()}
				n := newTestNode(t, "a", h.hooks())
				peer := NodeID{Name: "b", Incarnation: 1}
				s := &cancelledStream{cancelled: make(chan struct{}), recv: make(chan error, 1)}
				l := testOutLink(t, n, peer)
				l.stream, l.cancel, l.written = s, sync.OnceFunc(func() { close(s.cancelled) }), make(chan struct{})
				n.mu.Lock()
				n.record("b").out, n.record("b").in = l, &inLink{peer: peer, done: make(chan struct{})}
				n.mu.Unlock()
				l.start()
				if err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait() // the writer waits in Send
				switch closer {
				case "stop":
					returned := stopping(t, n, h.dead)
					synctest.Wait() // Stop waits for the link to end
					s.recv <- errors.New("reset")
					if returned() {
						t.Fatal("Stop returned while the writer ran OnDeadLetter")
					}
					return
				case "stop cut short":
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					stopped := make(chan error, 1)
					go func() { stopped <- n.Stop(ctx) }()
					synctest.Wait()
					s.recv <- errors.New("reset")
					<-h.dead.entered
					if err := <-stopped; !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("Stop: %v", err)
					}
					if stopping(t, n, h.dead)() {
						t.Fatal("a later Stop returned while the writer ran OnDeadLetter")
					}
					return
				case "reader":
					s.recv <- errors.New("reset")
				case "disconnect":
					disconnected := make(chan struct{})
					go func() { n.Disconnect("b"); close(disconnected) }()
					<-h.dead.entered
					<-disconnected // while the writer's hook is held
				}
				if stopsAfter(t, n, h.dead) {
					t.Fatal("Stop returned while the writer ran OnDeadLetter")
				}
			})
		})
	}
}

// Once the node stopped, which leaves no copy of its out links, dropping one
// changes no copy.
func TestALinkDroppedAfterStopChangesNoCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		n.mu.Lock()
		n.setOut(n.record("b"), "b", nil)
		n.mu.Unlock()
		if n.outs.Load() != nil {
			t.Fatal("a copy came back")
		}
	})
}
