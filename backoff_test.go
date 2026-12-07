package proc_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

func withBackoff(limit time.Duration, more ...func(name string, cfg *proc.Config)) []proctest.Option {
	return []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
		cfg.DialBackoff = limit
		for _, fn := range more {
			fn(name, cfg)
		}
	})}
}

// downLink is a's outbound link to b while dials to b are backed off.
func downLink(t *testing.T, a *proc.Node) proc.LinkInfo {
	t.Helper()
	return downLinkTo(t, a, "b")
}

// downLinkTo is n's outbound link to peer while dials to it are backed off.
func downLinkTo(t *testing.T, n *proc.Node, peer string) proc.LinkInfo {
	t.Helper()
	for _, l := range n.Info().Links {
		if l.Peer.Name == peer && l.Outbound && l.State == proc.LinkDown {
			return l
		}
	}
	t.Fatalf("no down link to %s in %+v", peer, n.Info().Links)
	return proc.LinkInfo{}
}

func backedOff(err error) bool {
	le, ok := errors.AsType[*proc.LinkError](err)
	return ok && le.Unsent && errors.Is(err, proc.ErrNoConnection) && strings.Contains(err.Error(), "next dial in")
}

func TestDialBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The first wait is a 32nd of an hour, longer than the test.
		c := proctest.NewWith(t, withBackoff(time.Hour), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		toB := proc.Named[*testpb.Ping]("b", "x")
		send := func() error { return toB.Send(t.Context(), a, &testpb.Ping{}) }

		c.Partition("a", "b")
		if err := send(); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
			t.Fatalf("first send must dial, and fail: %v", err)
		}
		// The next one does not dial: it fails at once, saying why the dial did.
		if err := send(); !backedOff(err) || !strings.Contains(err.Error(), "partitioned") {
			t.Fatalf("got %v", err)
		}
		if l := downLink(t, a); !strings.Contains(l.LastError, "partitioned") || time.Until(l.RetryAt) < time.Minute {
			t.Fatalf("%+v", l)
		}

		// The network heals, which a cannot know: it keeps failing at once,
		// until b reaches it.
		c.Heal("a", "b")
		if err := send(); !backedOff(err) {
			t.Fatalf("got %v", err)
		}
		if err := proc.Named[*testpb.Ping]("a", "x").Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "b's link to a", func() bool { return slices.Contains(peersOf(a), "b") })
		if err := send(); err != nil {
			t.Fatal(err)
		}
		for _, l := range a.Info().Links {
			if l.State == proc.LinkDown {
				t.Fatalf("a link is still down: %+v", l)
			}
		}
	})
}

// Membership reporting the peer up ends the wait.
func TestDialBackoffEndsWhenMembershipSaysUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, withBackoff(time.Hour, func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Membership = m
			}
		}), "a", "b")
		a := c.Node("a")
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}) }

		c.Partition("a", "b")
		_ = send()
		c.Heal("a", "b")
		if err := send(); !backedOff(err) {
			t.Fatalf("got %v", err)
		}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: c.Node("b").ID().Incarnation}, Up: true}
		eventually(t, "a send to b", func() bool { return send() == nil })
	})
}

// So does Membership reporting it up with no incarnation, after a has seen
// one.
func TestDialBackoffEndsWhenMembershipSaysUpAsWhicheverIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, withBackoff(time.Hour, func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Membership = m
			}
		}), "a", "b")
		a := c.Node("a")
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}) }
		c.Partition("a", "b")
		_ = send()
		// a hears of b's incarnation, which ends the wait; the next dial fails.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: c.Node("b").ID().Incarnation}, Up: true}
		flush(m)
		_ = send()
		c.Heal("a", "b")
		if err := send(); !backedOff(err) {
			t.Fatalf("got %v", err)
		}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b"}, Up: true}
		eventually(t, "a send to b", func() bool { return send() == nil })
	})
}

// The first send after the wait dials again.
func TestDialBackoffRetriesAfterTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(3200*time.Millisecond), "a", "b") // the first wait is 100ms
		a := c.Node("a")
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}) }

		c.Partition("a", "b")
		for i := range 3 {
			if err := send(); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
				t.Fatalf("send %d must dial, and fail: %v", i, err)
			}
			time.Sleep(time.Until(downLink(t, a).RetryAt))
		}
		c.Heal("a", "b")
		if err := send(); err != nil {
			t.Fatal(err)
		}
	})
}

// unreachable makes a's dials to b fail, while b reaches a: a one-way
// partition, or a peer behind an address this node cannot route to. gate, if
// set, holds each dial until it returns.
func unreachable(gate func()) func(name string, cfg *proc.Config) {
	return func(name string, cfg *proc.Config) {
		if name != "a" {
			return
		}
		cfg.Resolver = proc.ResolverFunc(func(_ context.Context, node string) (string, error) {
			if node != "b" {
				return "passthrough:///" + node, nil
			}
			if gate != nil {
				gate()
			}
			return "", errors.New("no route to b")
		})
	}
}

// A reply or a Down that a cannot route to b would be lost without b ever
// knowing, since b's own link to a stays up. a cuts that link instead, so b
// sees a as unreachable: its call fails, its monitor fires.
// Guards I05, I13.
func TestUnroutableReplyOrDownCutsThePeersLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(unreachable(nil))}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		echo, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Reply(m.Body, nil)
			}
		}, proc.WithName("echo"))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		// A reply from a process. b is told why its link went, and that its
		// call may have been handled: it was.
		_, err = proc.Named[*testpb.Ping]("a", "echo").Call[*testpb.Ping](ctx, b, &testpb.Ping{})
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || le.Unsent || !strings.Contains(err.Error(), "a cannot reach b back: no route to b") {
			t.Fatalf("call: %v", err)
		}
		// A reply a sends while dispatching b's frame: no such process.
		if _, err := proc.Named[*testpb.Ping]("a", "nobody").Call[*testpb.Ping](ctx, b, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("call to nobody: %v", err)
		}
		// A Down.
		downs := make(chan proc.Down, 1)
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error {
			p.Monitor(echo)
			m, err := p.Receive()
			if err != nil {
				return err
			}
			downs <- *m.Down
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "b's link to a", func() bool { return slices.Contains(peersOf(a), "b") })
		if err := a.Exit(ctx, echo, "bye"); err != nil {
			t.Fatal(err)
		}
		select {
		case d := <-downs:
			if d.Reason != proc.ReasonNoConnection {
				t.Fatalf("down: %+v", d)
			}
		case <-ctx.Done():
			t.Fatal("the monitor never fired")
		}
	})
}

// A watch a cannot send to b fires on a alone, with noconnection, while b's
// own link to a would stay up and b's watches of a's processes never fire.
// a cuts that link instead, so b sees a as unreachable too.
// Guards I38.
func TestAWatchThatCannotGoCutsThePeersLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(unreachable(nil))}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		watcherOf := func(target <-chan proc.PID, downs chan<- proc.Down) func(*proc.Process[proto.Message]) error {
			return func(p *proc.Process[proto.Message]) error {
				p.Monitor(<-target)
				m, err := p.Receive()
				if err != nil {
					return err
				}
				downs <- *m.Down
				<-p.Context().Done() // its watcher on the other node sees no exit
				return nil
			}
		}
		toA, toB := make(chan proc.PID, 1), make(chan proc.PID, 1)
		downsA, downsB := make(chan proc.Down, 1), make(chan proc.Down, 1)
		onA, err := a.Spawn(watcherOf(toA, downsA))
		if err != nil {
			t.Fatal(err)
		}
		onB, err := b.Spawn(watcherOf(toB, downsB))
		if err != nil {
			t.Fatal(err)
		}
		toB <- onA.PID()
		eventually(t, "b's link to a", func() bool { return slices.Contains(peersOf(a), "b") })
		toA <- onB.PID()
		for node, downs := range map[string]chan proc.Down{"a": downsA, "b": downsB} {
			select {
			case d := <-downs:
				if d.Reason != proc.ReasonNoConnection {
					t.Fatalf("%s's down: %+v", node, d)
				}
			case <-ctx.Done():
				t.Fatalf("%s's monitor never fired", node)
			}
		}
	})
}

// While b reaches a, a shows both links to b: b's, up, and its own, down.
// Disconnect forgets the failed dials.
func TestDialBackoffWhileThePeerReachesUs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(time.Hour, unreachable(nil)), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}) }

		if err := proc.Named[*testpb.Ping]("a", "x").Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "b's link to a", func() bool { return slices.Contains(peersOf(a), "b") })
		if err := send(); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
			t.Fatalf("got %v", err)
		}
		links := a.Info().Links
		if len(links) != 2 || !links[0].Outbound || links[0].State != proc.LinkDown || links[1].Outbound || links[1].State != proc.LinkUp {
			t.Fatalf("%+v", links)
		}
		if err := send(); !backedOff(err) {
			t.Fatalf("got %v", err)
		}
		if !a.Disconnect("b") {
			t.Fatal("nothing to disconnect")
		}
		if err := send(); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
			t.Fatalf("after Disconnect, the send must dial: %v", err)
		}
	})
}

// Once the wait has passed, one send dials again, and the others do not wait
// for it: a hung peer holds one sender at a time.
func TestDialBackoffProbesAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		entered, release := make(chan struct{}), make(chan struct{})
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", DialBackoff: 3200 * time.Millisecond,
			Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
				if calls.Add(1) == 2 {
					close(entered)
					<-release
				}
				return "", errors.New("no route")
			})})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}) }

		_ = send()
		time.Sleep(time.Until(downLink(t, n).RetryAt))
		probe := make(chan error, 1)
		go func() { probe <- send() }()
		<-entered
		// Bounded: a send that joined the dial would wait for release forever.
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if err := proc.Named[*testpb.Ping]("b", "x").Send(ctx, n, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "the next dial is under way") {
			t.Fatalf("got %v", err)
		}
		close(release)
		if err := <-probe; !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
			t.Fatalf("probe: %v", err)
		}
	})
}

// A dial under way when Disconnect forgets the backoff starts none when it
// fails: it began before.
func TestDisconnectForgetsADialUnderWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		gate := func() {
			once.Do(func() { close(entered) })
			<-release
		}
		c := proctest.NewWith(t, withBackoff(time.Hour, unreachable(gate)), "a", "b")
		a := c.Node("a")
		send := func() error { return proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}) }

		dialed := make(chan error, 1)
		go func() { dialed <- send() }()
		<-entered
		a.Disconnect("b")
		close(release)
		if err := <-dialed; !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("got %v", err)
		}
		if err := send(); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
			t.Fatalf("the send must dial: %v", err)
		}
	})
}

// In a one-way partition the peer keeps reaching this node, and each time the
// next send dials it at once; but the wait keeps doubling, so the peer's
// reconnects do not turn every reply into a dial of its own. The peer's
// links end as soon as they come up, cut for the replies that cannot go, so
// it backs off too, rather than open one for every call.
func TestDialBackoffInAOneWayPartition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(time.Hour, unreachable(nil)), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				_ = m.Reply(m.Body, nil)
			}
		}, proc.WithName("echo")); err != nil {
			t.Fatal(err)
		}
		call := func() error {
			_, err := proc.Named[*testpb.Ping]("a", "echo").Call[*testpb.Ping](t.Context(), b, &testpb.Ping{})
			return err
		}
		var waits []time.Duration
		for range 2 {
			if err := call(); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "a cannot reach b back: no route to b") {
				t.Fatalf("got %v", err)
			}
			waits = append(waits, time.Until(downLink(t, a).RetryAt))
			if err := call(); !backedOff(err) || !strings.Contains(err.Error(), "after it came up: rpc error: code = Unavailable desc = proc: a cannot reach b back") {
				t.Fatalf("b must back off: %v", err)
			}
			time.Sleep(time.Until(downLinkTo(t, b, "a").RetryAt))
		}
		// A 32nd of an hour, less up to a fifth; then twice that.
		if waits[0] > 113*time.Second || waits[1] < 150*time.Second {
			t.Fatalf("waits %v", waits)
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
			if err := proc.AddrOf[*testpb.Ping](proc.PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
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

var unreachableB = proc.ResolverFunc(func(context.Context, string) (string, error) {
	return "", errors.New("unreachable")
})

// Each failed dial doubles the wait, from a 32nd of DialBackoff up to it,
// each less up to a fifth; a backoff left alone for DialBackoff is kept, and
// forgotten once left longer.
func TestDialBackoffDoublesUpToItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 40 * time.Nanosecond
		a := lone(t, proc.Config{DialBackoff: limit, Resolver: unreachableB})
		for _, wait := range []time.Duration{1, 2, 4, 8, 16, 32, 40, 40} {
			if err := toB.Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || backedOff(err) {
				t.Fatalf("the send after the wait must dial, and fail: %v", err)
			}
			retry := downLink(t, a).RetryAt
			if got := time.Until(retry); got > wait || 5*got <= 4*wait {
				t.Fatalf("a waits %v, want %v less up to a fifth", got, wait)
			}
			time.Sleep(time.Until(retry))
		}
		time.Sleep(limit)
		downLink(t, a)
		time.Sleep(time.Nanosecond)
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("a backoff left alone for longer than DialBackoff: %+v", links)
		}
	})
}

// The first wait is jittered down by up to a fifth.
func TestDialBackoffJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := lone(t, proc.Config{DialBackoff: 32 * time.Second, Resolver: unreachableB}) // waits a second
		var most time.Duration
		for range 200 {
			_ = toB.Send(t.Context(), a, &testpb.Ping{})
			jitter := time.Second - time.Until(downLink(t, a).RetryAt)
			if jitter < 0 || jitter >= time.Second/5 {
				t.Fatalf("jittered by %v", jitter)
			}
			most = max(most, jitter)
			a.Disconnect("b") // forgets the backoff
		}
		// Uniform jitter stays under a sixth in 200 waits with odds of (5/6)^200,
		// under 1e-15.
		if most <= time.Second/6 {
			t.Fatalf("the most jitter in 200 waits is %v", most)
		}
	})
}

// A link that ends DialTimeout after it came up, not within it, is not
// young: the next send dials at once.
func TestALinkThatLastedDialTimeoutIsNotYoung(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(time.Hour, func(_ string, cfg *proc.Config) { cfg.DialTimeout = time.Second }), "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		l, _ := outbound(a)
		time.Sleep(time.Until(l.EstablishedAt.Add(time.Second)))
		b.Disconnect("a")
		synctest.Wait()
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatalf("after a link that lasted DialTimeout: %v", err)
		}
	})
}

// A link that ends young doubles the wait its dial came after, and says why.
func TestAYoungLinkDoublesTheWaitBeforeIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, withBackoff(32*time.Second), "a", "b") // the first wait is a second
		a, b := c.Node("a"), c.Node("b")
		c.Partition("a", "b")
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatal(err)
		}
		time.Sleep(time.Until(downLink(t, a).RetryAt))
		c.Heal("a", "b")
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		synctest.Wait()
		l := downLink(t, a)
		if wait := time.Until(l.RetryAt); wait > 2*time.Second || 5*wait <= 8*time.Second {
			t.Fatalf("after a wait of a second, a waits %v", wait)
		}
		if !strings.Contains(l.LastError, "its link ended") {
			t.Fatalf("LastError %q", l.LastError)
		}
	})
}

// With DialBackoff negative, a link that ends young backs nothing off, and
// the log does not say it does.
func TestNoBackoffIsLoggedWithoutOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(logs)), proctest.WithConfig(func(_ string, cfg *proc.Config) {
			cfg.DialBackoff = -1
		})}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		synctest.Wait()
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		for _, m := range logs.messages() {
			if strings.Contains(m, "backing off") {
				t.Fatalf("logged %q", m)
			}
		}
	})
}

// A dial that fails once its node has stopped leaves no backoff behind.
func TestAStoppedNodeListsNoLinks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		a := lone(t, proc.Config{Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			<-release
			return "", errors.New("unreachable")
		})})
		go func() { _ = toB.Send(t.Context(), a, &testpb.Ping{}) }()
		synctest.Wait()
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(context.Background()) }()
		synctest.Wait()
		close(release)
		if err := <-stopped; err != nil {
			t.Fatal(err)
		}
		if links := a.Info().Links; len(links) != 0 {
			t.Fatalf("links %+v", links)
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
		if err := sink.Send(t.Context(), w.start("b", 2), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		a.Disconnect("b")
		w.mu.Lock()
		w.routes["b"] = "nowhere"
		w.mu.Unlock()
		if err := proc.AddrOf[*testpb.Ping](proc.PID{Node: "b", Incarnation: 2, ID: 1}).Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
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

// A dial that reaches an old incarnation backs off as a failed dial does,
// and says why: the sends that then fail at once, and LastError, name the
// incarnation it refused.
func TestABackoffFromAnOldIncarnationSaysWhy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.DialBackoff = time.Hour })
		old := w.start("b", 1)
		b := w.start("b", 2)
		sink, got := collector(t, a)
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		w.route(old)
		to := proc.Named[*testpb.Ping]("b", "x")
		if err := to.Send(t.Context(), a, &testpb.Ping{}); !isStale(err, "b#1", "b#2") {
			t.Fatalf("got %v", err)
		}
		const why = "b#1 is an old incarnation: a has seen b#2"
		if l := downLink(t, a); !strings.Contains(l.LastError, why) {
			t.Fatalf("LastError %q", l.LastError)
		}
		if err := to.Send(t.Context(), a, &testpb.Ping{}); !backedOff(err) || !strings.Contains(err.Error(), why) {
			t.Fatalf("got %v", err)
		}
	})
}
