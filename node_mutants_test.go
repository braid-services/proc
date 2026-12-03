package proc_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// lone is a node of cfg, with AdmitAll and a resolver that knows no one
// unless cfg has its own, stopped when the test ends.
func lone(t *testing.T, cfg proc.Config) *proc.Node {
	t.Helper()
	cfg.Admit = proc.AdmitAll
	cfg.Name = cmp.Or(cfg.Name, "a")
	if cfg.Resolver == nil {
		cfg.Resolver = proc.StaticResolver{}
	}
	n, err := proc.NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// A node made while the clock stands still gets one more than the
// incarnation picked last.
func TestIncarnationIsOneMoreWhileTheClockStandsStill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := lone(t, proc.Config{}), lone(t, proc.Config{})
		if second.ID().Incarnation != first.ID().Incarnation+1 {
			t.Fatalf("incarnation %d after %d", second.ID().Incarnation, first.ID().Incarnation)
		}
	})
}

func TestNewNodeRefusesAnEmptyName(t *testing.T) {
	if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Resolver: proc.StaticResolver{}}); err == nil {
		t.Fatal("a node with no name")
	}
}

// Config.DialTimeout defaults to 5s: a dial whose peer does not resolve
// gives up then.
func TestDialTimeoutDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var waited time.Duration
		n := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			waited = time.Since(start)
			return "", ctx.Err()
		})})
		if err := n.SendTo(context.Background(), proc.PID{Node: "b", Incarnation: 1, ID: 1}, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("send: %v", err)
		}
		if waited != 5*time.Second {
			t.Fatalf("the dial gave up after %v", waited)
		}
	})
}

// Config.DialBackoff defaults to 5s: the first wait after a failed dial is a
// 32nd of it, up to a fifth less, and it starts over for a peer left alone
// for longer than that.
func TestDialBackoffDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		first := 5 * time.Second / 32
		retry := func() time.Duration {
			t.Helper()
			if err := n.SendTo(t.Context(), proc.PID{Node: "b", Incarnation: 1, ID: 1}, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
				t.Fatalf("send: %v", err)
			}
			links := n.Info().Links
			i := slices.IndexFunc(links, func(l proc.LinkInfo) bool { return l.Peer.Name == "b" })
			if i < 0 {
				t.Fatal("no wait")
			}
			wait := time.Until(links[i].RetryAt)
			if wait < first*4/5 || wait > first {
				t.Fatalf("waits %v", wait)
			}
			return wait
		}
		time.Sleep(retry() + 5*time.Second + time.Millisecond)
		retry()
	})
}

// Start fails with the error a Membership's Watch returns, even when ctx
// ended the Watch.
func TestStartFailsWithTheWatchsError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errWatch := errors.New("no watch")
		n := lone(t, proc.Config{Membership: membershipFunc(func(ctx context.Context) (<-chan proc.MemberEvent, error) {
			<-ctx.Done()
			return nil, errWatch
		})})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := n.Start(ctx); !errors.Is(err, errWatch) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestStartedAtIsWhenStartRan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		time.Sleep(time.Hour)
		start := time.Now()
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Hour)
		if got := n.Info().StartedAt; !got.Equal(start) {
			t.Fatalf("started at %v, not %v", got, start)
		}
	})
}

func TestDialFailsWithTheResolversError(t *testing.T) {
	errNoAddr := errors.New("no address")
	n := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) { return "", errNoAddr })})
	if cc, err := n.Dial(t.Context(), "b"); !errors.Is(err, errNoAddr) || cc != nil {
		t.Fatalf("got %v, %v", cc, err)
	}
}

// A PID of another node, or of another incarnation of this one, is no
// process of this node, whatever its ID.
func TestAProcessIsOfThisNodeAndIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		pid := spawnEcho(t, n).PID()
		if _, ok := n.Process(pid); !ok {
			t.Fatal("not found")
		}
		for _, other := range []proc.PID{
			{Node: "b", Incarnation: pid.Incarnation, ID: pid.ID},
			{Node: pid.Node, Incarnation: pid.Incarnation + 1, ID: pid.ID},
		} {
			if _, ok := n.Process(other); ok {
				t.Fatalf("%v found", other)
			}
		}
	})
}

// A call from the node asks its callee for no watch: the callee's Watch
// places none.
func TestACallFromTheNodeAsksForNoWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		e, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Watch(p.Addr().PID())
				_ = m.Reply(&testpb.Pong{}, nil)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.CallTo[*testpb.Pong](t.Context(), e, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if info, _ := n.Process(e.PID()); info.Watchers != 0 {
			t.Fatalf("%d watchers", info.Watchers)
		}
	})
}

// lookupNames is a Names store that only looks names up, in held.
type lookupNames struct {
	proc.Names
	held map[string]proc.PID
}

func (l *lookupNames) Lookup(name string) (proc.PID, bool) {
	pid, ok := l.held[name]
	return pid, ok
}

// Wait finds a process of this node by its global name, and a target with no
// node is no process of this one.
func TestWaitForAGlobalName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := &lookupNames{}
		n := lone(t, proc.Config{Names: names})
		e := spawnEcho(t, n)
		names.held = map[string]proc.PID{"svc": e.PID()}
		reason := make(chan string, 1)
		go func() {
			r, err := n.Wait(t.Context(), proc.Global{Name: "svc"})
			if err != nil {
				r = err.Error()
			}
			reason <- r
		}()
		synctest.Wait()
		if err := n.Exit(t.Context(), e.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		if r := <-reason; r != "done" {
			t.Fatalf("got %q", r)
		}
		if _, err := n.Wait(t.Context(), proc.PID{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("no node: %v", err)
		}
	})
}

// sendHooks records whether each send was remote.
type sendHooks struct {
	proc.NopHooks
	mu     sync.Mutex
	remote []bool
}

func (h *sendHooks) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remote = append(h.remote, s.Remote)
	return md, nil
}

func TestSendInfoSaysWhetherTheTargetIsRemote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &sendHooks{}
		n := lone(t, proc.Config{Hooks: h})
		_ = n.SendTo(t.Context(), proc.PID{Node: "a", Incarnation: n.ID().Incarnation, ID: 99}, &testpb.Ping{})
		_ = n.SendTo(t.Context(), proc.PID{Node: "b", Incarnation: 1, ID: 1}, &testpb.Ping{})
		h.mu.Lock()
		defer h.mu.Unlock()
		if !slices.Equal(h.remote, []bool{false, true}) {
			t.Fatalf("remote %v", h.remote)
		}
	})
}

// A process counts what it sends and calls, and shows a call it waits on
// while it waits, and no more once the call has returned.
func TestProcessCountsItsSendsAndCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		called, answer := make(chan struct{}), make(chan struct{})
		callee, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			close(called)
			<-answer
			_ = m.Reply(&testpb.Pong{}, nil)
			_, err = p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		sink, _ := collector(t, n)
		gate := make(chan struct{})
		defer close(gate)
		caller, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if err := p.SendTo(sink, &testpb.Ping{}); err != nil {
				return err
			}
			if _, err := callee.Call[*testpb.Pong](context.Background(), p, &testpb.Ping{}); err != nil {
				return err
			}
			<-gate
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		check := func(state proc.ProcessState, inFlight uint32) {
			t.Helper()
			synctest.Wait()
			info, _ := n.Process(caller.PID())
			if info.State != state || info.CallsInFlight != inFlight || info.Sent != 2 {
				t.Fatalf("state %v, %d calls in flight, %d sent", info.State, info.CallsInFlight, info.Sent)
			}
		}
		<-called
		check(proc.StateWaitingReply, 1)
		close(answer)
		check(proc.StateRunning, 0)
	})
}

// receiveHooks passes on how long each Ping waited in its mailbox.
type receiveHooks struct {
	proc.NopHooks
	waited chan time.Duration
}

func (h receiveHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if _, ok := r.Body.(*testpb.Ping); ok {
		h.waited <- r.Waited
	}
	return md, nil
}

func TestReceiveInfoSaysHowLongAMessageWaited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := receiveHooks{waited: make(chan time.Duration, 1)}
		n := lone(t, proc.Config{Hooks: h})
		gate := make(chan struct{})
		late, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-gate
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := late.Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		close(gate)
		if waited := <-h.waited; waited != time.Second {
			t.Fatalf("waited %v", waited)
		}
	})
}

// deadlineEcho answers a call with its deadline in Unix nanoseconds, 0 for
// none.
func deadlineEcho(p *proc.Process[*testpb.Ping]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		var at int64
		if d, ok := m.Deadline(); ok {
			at = d.UnixNano()
		}
		_ = m.Reply(&testpb.Pong{N: at}, nil)
	}
}

// pastDeadline is a context whose deadline has passed and that is not done
// yet: its timer has still to fire.
type pastDeadline struct{ context.Context }

func (pastDeadline) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }

// A remote call whose deadline has just passed still has one at its callee.
func TestACallWhoseDeadlineJustPassedStillHasOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		callee, err := c.Node("b").Spawn(deadlineEcho)
		if err != nil {
			t.Fatal(err)
		}
		r, err := callee.Call[*testpb.Pong](pastDeadline{t.Context()}, c.Node("a"), &testpb.Ping{})
		if err != nil || r.N == 0 {
			t.Fatalf("got %v, %v", r, err)
		}
	})
}

// A deadline past what Unix nanoseconds can say is the latest they can; one
// short of it is itself.
func TestDeadlinesNearTheLatest(t *testing.T) {
	n := lone(t, proc.Config{})
	callee, err := n.Spawn(deadlineEcho)
	if err != nil {
		t.Fatal(err)
	}
	latest := time.Unix(0, math.MaxInt64)
	for _, tc := range []struct {
		deadline time.Time
		want     int64
	}{
		{latest.Add(-time.Second / 2), math.MaxInt64 - int64(time.Second/2)},
		{latest.Add(time.Second / 2), math.MaxInt64},
	} {
		ctx, cancel := context.WithDeadline(t.Context(), tc.deadline)
		r, err := callee.Call[*testpb.Pong](ctx, n, &testpb.Ping{})
		cancel()
		if err != nil || r.N != tc.want {
			t.Fatalf("deadline %v: got %v, %v", tc.deadline, r, err)
		}
	}
}

// A call pending on a peer whose link ended with no error fails with
// ErrNoConnection as its LinkError's cause.
func TestACallOnALinkThatEndedCleanlyFailsWithNoConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		called := make(chan struct{})
		silent, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			close(called)
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		failed := make(chan error, 1)
		go func() {
			_, err := silent.Call[*testpb.Pong](context.Background(), a, &testpb.Ping{})
			failed <- err
		}()
		<-called
		if !b.Disconnect("a") {
			t.Fatal("no link from a")
		}
		err = <-failed
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || le.Err != proc.ErrNoConnection {
			t.Fatalf("got %v", err)
		}
	})
}

func TestMetadataKeysMustBeUTF8ToTravel(t *testing.T) {
	n := lone(t, proc.Config{})
	ctx := proc.WithMetadata(t.Context(), proc.Metadata{"\xff": "v"})
	if err := n.SendTo(ctx, proc.PID{Node: "b", Incarnation: 1, ID: 1}, &testpb.Ping{}); err == nil || !strings.Contains(err.Error(), "not valid UTF-8") {
		t.Fatalf("got %v", err)
	}
}

// A second Stop returns at once, though a process outlived the first.
func TestASecondStopReturnsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := lone(t, proc.Config{})
		block := make(chan struct{})
		defer close(block)
		if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { <-block; return nil }); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := n.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first: %v", err)
		}
		again, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		start := time.Now()
		if err := n.Stop(again); err != nil || time.Since(start) != 0 {
			t.Fatalf("second: %v after %v", err, time.Since(start))
		}
	})
}

// upGate holds OnLinkUp until gate is closed.
type upGate struct {
	proc.NopHooks
	gate chan struct{}
}

func (h upGate) OnLinkUp(proc.NodeID) { <-h.gate }

// Stop waits for a link a peer opened to be announced: no hook runs once it
// has returned.
func TestStopWaitsForAnInboundLinkUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := upGate{gate: make(chan struct{})}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = h
			}
		})}, "a", "b")
		a := c.Node("a")
		sink, _ := collector(t, a)
		if err := sink.Send(t.Context(), c.Node("b"), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // a's OnLinkUp for b waits on the gate
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(context.Background()) }()
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("Stop returned while OnLinkUp ran: %v", err)
		default:
		}
		close(h.gate)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
	})
}

// downGate holds OnLinkDown until gate is closed.
type downGate struct {
	proc.NopHooks
	gate chan struct{}
}

func (h downGate) OnLinkDown(proc.NodeID, error) { <-h.gate }

// A dial that waits for the end of the peer's last session to be carried out
// gives up when the node stops.
func TestStopEndsADialWaitingForTheLastSessionsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := downGate{gate: make(chan struct{})}
		defer close(h.gate)
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = h
			}
		})}, "a", "b")
		a := c.Node("a")
		sink, got := collector(t, c.Node("b"))
		if err := sink.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		go a.Disconnect("b") // its OnLinkDown waits on the gate
		synctest.Wait()
		sent := make(chan error, 1)
		go func() { sent <- sink.Send(context.Background(), a, &testpb.Ping{}) }()
		synctest.Wait() // the dial waits for the session's end
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := a.Stop(ctx); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if err := <-sent; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("send: %v", err)
		}
	})
}

// Stop ends the links its peers opened, and a peer that only had one sees
// this node gone.
func TestStopEndsTheLinksPeersOpened(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		sink, got := collector(t, a)
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		if err := a.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		waitNoPeer(t, b, "a")
	})
}

// listed is a's members as name#incarnation.
func listed(a *proc.Node) string {
	var out []string
	for _, m := range a.Members() {
		out = append(out, fmt.Sprintf("%s#%d", m.Name, m.Incarnation))
	}
	return strings.Join(out, " ")
}

// Each event changes the member it names as Members has it: up as whichever
// incarnation, or reported up again moved or as a newer one, it is listed
// anew; down as the incarnation listed, or up as whichever but unlistable,
// it is unlisted. This node's own record is not replaced by an older one.
func TestMembersFollowEachEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &memberHooks{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h), proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.Membership = m
			cfg.Incarnation = 10
		})}, "a")
		a := c.Node("a")
		event := func(up bool, mb proc.Member) { m.events <- proc.MemberEvent{Up: up, Member: mb} }
		event(true, proc.Member{Name: "a", Incarnation: 10})
		event(true, proc.Member{Name: "a", Incarnation: 9})
		event(true, proc.Member{Name: "x", Incarnation: 5})
		event(true, proc.Member{Name: "x"})
		event(true, proc.Member{Name: "y", Incarnation: 5})
		event(false, proc.Member{Name: "y", Incarnation: 5})
		event(true, proc.Member{Name: "w", Incarnation: 1})
		event(false, proc.Member{Name: "w", Incarnation: 1, Addr: "\xff"})
		event(true, proc.Member{Name: "v", Incarnation: 3})
		event(true, proc.Member{Name: "v", Metadata: map[string]string{"k": "\xff"}})
		event(true, proc.Member{Name: "u", Incarnation: 1, Addr: "p"})
		event(true, proc.Member{Name: "u", Incarnation: 2, Addr: "p"})
		event(true, proc.Member{Name: "u", Incarnation: 2, Addr: "q"})
		event(true, proc.Member{Name: "u", Incarnation: 2, Addr: "q"})
		flush(m)
		if got := listed(a); got != "a#10 u#2 x#0" {
			t.Fatalf("members %q", got)
		}
		want := []string{
			"up a#10map[]",
			"up x#5map[]", "up x#0map[]",
			"up y#5map[]", "down y#5map[]",
			"up w#1map[]", "down w#1map[]",
			"up v#3map[]", "down v#3map[]",
			"up u#1map[]", "up u#2map[]", "up u#2map[]",
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		if !slices.Equal(h.log, want) {
			t.Fatalf("announced\n%s\nwant\n%s", strings.Join(h.log, "\n"), strings.Join(want, "\n"))
		}
	})
}

// A member reported down as the incarnation listed goes, though a newer one
// has linked with this node since.
func TestAMemberGoesDownThoughANewerOneLinked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.Membership = m })
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "b", Incarnation: 1}}
		flush(m)
		if got := listed(a); got != "b#1" {
			t.Fatalf("members %q", got)
		}
		b := w.start("b", 2)
		sink, got := collector(t, a)
		if err := b.SendTo(t.Context(), sink, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: 1}}
		flush(m)
		if got := listed(a); got != "" {
			t.Fatalf("members %q", got)
		}
	})
}

// linkDowns records the peers whose sessions ended.
type linkDowns struct {
	proc.NopHooks
	mu    sync.Mutex
	peers []string
}

func (h *linkDowns) OnLinkDown(peer proc.NodeID, _ error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.peers = append(h.peers, peer.Name)
}

// Membership reporting a peer gone ends the session with it, whichever way
// its one link goes, and none with a peer never linked.
func TestMembershipEndsASessionOfOneLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkDowns{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Membership, cfg.Hooks = m, h
			}
		})}, "a", "b", "c")
		a, b, cn := c.Node("a"), c.Node("b"), c.Node("c")
		// To b only: a monitor of a process of b.
		w, downs := watcher(t, a)
		silent, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		w.Monitor(silent)
		waitWatchers(t, b, silent.PID(), 1)
		// From c only: a message from c.
		sink, got := collector(t, a)
		if err := cn.SendTo(t.Context(), sink, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)

		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: b.ID().Incarnation}}
		if d := recv(t, downs).Down; d == nil || d.Reason != proc.ReasonNoConnection {
			t.Fatalf("got %+v", d)
		}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "c", Incarnation: cn.ID().Incarnation}}
		flush(m) // and zzz, never linked
		synctest.Wait()
		h.mu.Lock()
		defer h.mu.Unlock()
		if !slices.Equal(h.peers, []string{"b", "c"}) {
			t.Fatalf("sessions ended with %q", h.peers)
		}
	})
}

// A newer incarnation reported up counts its sessions from 0, once the links
// with the older one are gone.
func TestANewIncarnationReportedUpCountsSessionsFromZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.Membership = m })
		sink, got := collector(t, a)
		if err := w.start("b", 1).SendTo(t.Context(), sink, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "b", Incarnation: 2}}
		waitNoPeer(t, a, "b")
		if err := w.start("b", 2).SendTo(t.Context(), sink, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		var sessions []uint64
		for _, l := range a.Info().Links {
			if l.Peer.Name == "b" {
				sessions = append(sessions, l.Sessions)
			}
		}
		if !slices.Equal(sessions, []uint64{0}) {
			t.Fatalf("sessions %v", sessions)
		}
	})
}

// An older incarnation reported up does not end the wait for dials to the
// newest.
func TestAnOldIncarnationReportedUpLeavesTheBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.Membership, cfg.DialBackoff = m, time.Hour })
		sink, got := collector(t, a)
		if err := w.start("b", 2).SendTo(t.Context(), sink, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		a.Disconnect("b")
		w.mu.Lock()
		w.routes["b"] = "nowhere"
		w.mu.Unlock()
		if err := a.SendTo(t.Context(), proc.PID{Node: "b", Incarnation: 2, ID: 1}, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("send: %v", err)
		}
		backedOff := func() bool {
			return slices.ContainsFunc(a.Info().Links, func(l proc.LinkInfo) bool { return l.Peer.Name == "b" && !l.RetryAt.IsZero() })
		}
		if !backedOff() {
			t.Fatal("no backoff")
		}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "b", Incarnation: 1}}
		flush(m)
		if !backedOff() {
			t.Fatal("b#1 reported up ended the backoff from b#2")
		}
	})
}

// logBuffer is a bytes.Buffer for a logger that writes from many goroutines.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A member reported up that cannot be listed is logged as left out; one
// listed, or one reported down, is not.
func TestAMemberLeftOutIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logBuffer{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		proctest.NewWith(t, []proctest.Option{
			proctest.WithLogger(slog.New(slog.NewTextHandler(logs, nil))),
			proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Membership = m }),
		}, "a")
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "x", Incarnation: 1}}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "q\xff"}}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "r\xff"}}
		flush(m)
		if n := strings.Count(logs.String(), "left a member out"); n != 1 {
			t.Fatalf("logged %d times:\n%s", n, logs)
		}
	})
}
