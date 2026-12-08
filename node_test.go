package proc_test

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// A Stop never returns nil before a Stop's promise holds: one made during
// another returns at once, ErrNodeStopped, and one made after another that
// its ctx cut short waits, until its own ctx is done, for what it left
// running.
// Guards I11.
func TestAStopAfterAnotherWaitsForWhatItLeft(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(map[bool]string{false: "after one cut short", true: "during one"}[during], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := unstopped(t, proc.Config{})
				release := make(chan struct{})
				if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil }); err != nil {
					t.Fatal(err)
				}
				short := func() error {
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					defer cancel()
					return n.Stop(ctx)
				}
				first := make(chan error, 1)
				if during {
					go func() { first <- n.Stop(context.Background()) }()
					synctest.Wait()
				} else {
					first <- short()
				}
				if err := short(); during && !errors.Is(err, proc.ErrNodeStopped) || !during && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("a Stop while a process runs on: %v", err)
				}
				close(release)
				if err := <-first; during && err != nil || !during && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("the first Stop: %v", err)
				}
				if err := n.Stop(context.Background()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// A Stop that its ctx cuts short has stopped the node when it returns,
// though a process runs on: a send to a peer fails as after any Stop.
func TestAStopCutShortHasStoppedTheNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := unstopped(t, proc.Config{})
		release := make(chan struct{})
		if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil }); err != nil {
			t.Fatal(err)
		}
		cut, cancel := context.WithCancel(t.Context())
		cancel()
		err := n.Stop(cut)
		sent := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{})
		close(release)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Stop: %v", err)
		}
		if !errors.Is(sent, proc.ErrNodeStopped) {
			t.Fatalf("a send once Stop was cut short: %v", sent)
		}
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// A Stop after one that returned nil returns nil, even with its ctx done.
func TestAStopAfterAStoppedNodeReturnsNil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := unstopped(t, proc.Config{})
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		done, cancel := context.WithCancel(t.Context())
		cancel()
		for range 20 {
			if err := n.Stop(done); err != nil {
				t.Fatalf("a Stop with its ctx done, after the node stopped: %v", err)
			}
		}
	})
}

// deadHooks holds the first dead letter at its gate.
type deadHooks struct {
	dead *gate
}

// hooks are its methods, as Hooks.
func (h *deadHooks) hooks() proc.Hooks { return proc.Hooks{OnDeadLetter: h.OnDeadLetter} }

func (h *deadHooks) OnDeadLetter(proc.PID, proc.PID, proto.Message, string) { h.dead.pass() }

// A Stop leaves once its ctx is done, even while a hook holds a link it
// closes: the frame b's link dispatches is in OnDeadLetter. What it began
// goes on, and a later Stop waits for it. The test runs outside a bubble:
// closing the link waits on the link's mutex, which a bubble does not see
// as blocked; so its check that the later Stop waits is a window of real
// time, which may miss a Stop that returns early, never fail one that
// waits.
// Guards I11.
func TestStopLeavesWithItsContextWhileAHookHoldsALink(t *testing.T) {
	h := &deadHooks{}
	c := proctest.NewWith(t, []proctest.Option{hooksOn("b", h.hooks())}, "a", "b")
	h.dead = newGate(t) // opened before the cluster stops
	b := c.Node("b")
	if err := proc.Named[*testpb.Ping]("b", "nobody").Send(t.Context(), c.Node("a"), &testpb.Ping{}); err != nil {
		t.Fatal(err)
	}
	within(t, h.dead.entered, "dead letter")
	short, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- b.Stop(short) }()
	if err := within(t, stopped, "Stop, its ctx done, while a hook held a link"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop: %v", err)
	}
	later := make(chan error, 1)
	go func() { later <- b.Stop(context.Background()) }()
	select {
	case err := <-later:
		t.Fatalf("a later Stop returned while a hook held a link: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	h.dead.open()
	if err := within(t, later, "the later Stop"); err != nil {
		t.Fatal(err)
	}
}

// stopWaiters counts the goroutines of the caller's synctest bubble parked
// in a WaitGroup's Wait for this package: what a Stop waits on.
func stopWaiters() int {
	self := make([]byte, 128)
	self = self[:runtime.Stack(self, false)]
	header, _, _ := bytes.Cut(self, []byte("\n"))
	_, bubble, _ := bytes.Cut(header, []byte(", synctest bubble "))
	var all bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&all, 2)
	count := 0
	for g := range strings.SplitSeq(all.String(), "\n\n") {
		header, _, _ := strings.Cut(g, "\n")
		if strings.HasSuffix(header, ", synctest bubble "+string(bubble)) &&
			strings.Contains(g, "sync.(*WaitGroup).Wait") && strings.Contains(g, "braid.services/proc.") {
			count++
		}
	}
	return count
}

// Stops that their ctx cuts short share what they wait for: a retry leaves
// no goroutine of its own waiting for a process that will not exit.
// Guards I11.
func TestStopsCutShortShareTheirWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := unstopped(t, proc.Config{})
		release := make(chan struct{})
		if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { <-release; return nil }); err != nil {
			t.Fatal(err)
		}
		short := func() {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := n.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Stop: %v", err)
			}
		}
		short()
		synctest.Wait()
		first := stopWaiters()
		if first == 0 {
			close(release)
			t.Fatal("no goroutine waits for the process: stopWaiters sees none")
		}
		for range 8 {
			short()
		}
		synctest.Wait()
		got := stopWaiters()
		close(release)
		if got > first {
			t.Fatalf("%d goroutines wait for the process after 9 Stops, %d after one", got, first)
		}
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// A node name travels in the handshake's gRPC metadata, which carries
// printable ASCII only: NewNode refuses another, which a node could never
// dial out with, a send to a node so named dials nothing, and a member so
// named is not listed.
// Guards I19, I20.
func TestANodeNameIsPrintableASCII(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, name := range []string{"café", "a\tb", "a\x7f", " a", "a ", strings.Repeat("a", 16<<10+1)} {
			if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: name, Resolver: proc.StaticResolver{}}); err == nil {
				t.Fatalf("NewNode took the name %.10q", name)
			}
		}
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: strings.Repeat("a", 16<<10), Resolver: proc.StaticResolver{}}); err != nil {
			t.Fatalf("NewNode refused a name of 16 KiB: %v", err)
		}
		resolved := 0
		n := lone(t, proc.Config{
			Name: "a b~", // printable ASCII, space and all
			Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
				resolved++
				return "", errors.New("no address")
			}),
			Membership: proc.StaticMembership{"café": "passthrough:///café", "b": "passthrough:///b"},
		})
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := proc.Named[*testpb.Ping]("café", "x").Send(t.Context(), n, &testpb.Ping{}); err == nil || resolved != 0 {
			t.Fatalf("a send to café: %v, %d resolved", err, resolved)
		}
		eventually(t, "b listed", func() bool { return len(n.Members()) > 0 })
		if got := n.Members(); len(got) != 1 || got[0].Name != "b" {
			t.Fatalf("members %+v", got)
		}
	})
}

// Info lists a link either way: one this node only sends on, and one it
// only receives on.
func TestInfoListsALinkEitherWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := proc.AddrOf[*testpb.Ping](proc.Name{Node: "b", Name: "nobody"}).Send(ctx(t), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for _, tc := range []struct {
			n        *proc.Node
			peer     string
			outbound bool
		}{{a, "b", true}, {b, "a", false}} {
			links := tc.n.Info().Links
			if len(links) != 1 || links[0].Peer.Name != tc.peer || links[0].Outbound != tc.outbound || links[0].State != proc.LinkUp {
				t.Fatalf("%s's links %+v", tc.n.ID().Name, links)
			}
		}
	})
}

// Guards I19, I28.
func TestNewNodeValidation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll}); err == nil {
			t.Fatal("name required")
		}
		if _, err := proc.NewNode(proc.Config{Name: "a", Admit: proc.AdmitAll, Resolver: proc.StaticResolver{}, DialTimeout: -time.Second}); err == nil {
			t.Fatal("a negative DialTimeout taken")
		}
		for _, cfg := range []proc.Config{{MaxQueued: -1}, {MaxQueuedBytes: -1}} {
			cfg.Name, cfg.Admit, cfg.Resolver = "a", proc.AdmitAll, proc.StaticResolver{}
			if _, err := proc.NewNode(cfg); err == nil {
				t.Fatalf("a negative bound taken: %+v", cfg)
			}
		}
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "\xff", Resolver: proc.StaticResolver{}}); err == nil {
			t.Fatal("a name that is not UTF-8")
		}
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, MaxMessageSize: 1 << 10}); err == nil {
			t.Fatal("MaxMessageSize below the least taken")
		}
		// A node with peers needs Admit, or their replies could not reach it,
		// and a Resolver, or its replies could not reach them.
		for _, cfg := range []proc.Config{{Resolver: proc.StaticResolver{}}, {Membership: proc.StaticMembership{}}} {
			cfg.Name = "a"
			if _, err := proc.NewNode(cfg); err == nil || !strings.Contains(err.Error(), "Config.Admit is unset") {
				t.Fatalf("a node with peers and no Admit: %v", err)
			}
		}
		for _, cfg := range []proc.Config{{Admit: proc.AdmitAll}, {Admit: proc.AdmitAll, Membership: proc.StaticMembership{}}} {
			cfg.Name = "a"
			if _, err := proc.NewNode(cfg); err == nil || !strings.Contains(err.Error(), "Config.Resolver is unset") {
				t.Fatalf("a node that admits peers with no Resolver: %v", err)
			}
		}
		// Name is all a node needs: with no Resolver it knows no peer.
		n, err := proc.NewNode(proc.Config{Name: "a"})
		if err != nil {
			t.Fatal(err)
		}
		if n.ID().Name != "a" || n.ID().Incarnation == 0 || n.PID().Node != "a" || !n.Info().StartedAt.IsZero() {
			t.Fatalf("defaults: %+v", n.Info())
		}
		// Unknown peer: the resolver refuses, the error is a connection error.
		if err := proc.Named[*testpb.Ping]("nowhere", "x").Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("got %v", err)
		}
		if err := proc.AddrOf[*testpb.Ping](proc.PID{}).Send(t.Context(), n, &testpb.Ping{}); err == nil {
			t.Fatal("empty node must be an error")
		}
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := n.Stop(context.Background()); err != nil {
			t.Fatal("second stop")
		}
		if _, err := n.Spawn(echo); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("spawn after stop: %v", err)
		}
		if err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("send after stop: %v", err)
		}
	})
}

// Guards I25.
func TestGracefulStopSendsShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		w, ch := watcher(t, a)
		e, _ := b.Spawn(echo)
		w.Monitor(e)
		if _, err := e.Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		c.Stop("b")
		if m := recv(t, ch); m.Down == nil || m.Down.Reason != proc.ReasonShutdown {
			t.Fatalf("got %+v", m.Down)
		}
	})
}

func TestStopTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		block := make(chan struct{})
		_, _ = n.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error { <-block; return nil })
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := n.Stop(ctx); err == nil || !strings.Contains(err.Error(), "stop") {
			t.Fatalf("got %v", err)
		}
		close(block)
	})
}

// dialStuck sends from n to a peer whose dial is in progress, and gives up
// waiting for it once the resolver has been entered.
func dialStuck(t *testing.T, n *proc.Node, entered <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	go func() { <-entered; cancel() }()
	if err := proc.Named[*testpb.Ping]("b", "x").Send(ctx, n, &testpb.Ping{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

// Guards I25.
func TestStopWaitsForDials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A peer that never resolves: the dial ends at its timeout, and Stop
		// returns only after that.
		entered, ended := make(chan struct{}), make(chan struct{})
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", DialTimeout: 50 * time.Millisecond,
			Resolver: proc.ResolverFunc(func(ctx context.Context, _ string) (string, error) {
				close(entered)
				<-ctx.Done()
				close(ended)
				return "", ctx.Err()
			})})
		if err != nil {
			t.Fatal(err)
		}
		dialStuck(t, n, entered)
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ended:
		default:
			t.Fatal("Stop returned with a dial in flight")
		}
	})
}

func TestStopGivesUpOnADialThatWillNotEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A resolver that ignores its ctx: Stop waits for it only as long as its
		// own ctx allows.
		entered, release := make(chan struct{}), make(chan struct{})
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
			close(entered)
			<-release
			return "", errors.New("gone")
		})})
		if err != nil {
			t.Fatal(err)
		}
		defer close(release)
		dialStuck(t, n, entered)
		stop, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := n.Stop(stop); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
	})
}

// A call still waiting on a peer when its node stops fails, rather than wait
// for an answer that no link will bring.
func TestStopFailsCallsWaitingOnPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		called := make(chan struct{})
		if _, err := c.Node("b").Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			close(called)
			_, err := p.Receive() // never answers
			return err
		}, proc.WithName("silent")); err != nil {
			t.Fatal(err)
		}
		a := c.Node("a")
		failed := make(chan error, 1)
		go func() {
			_, err := proc.Named[*testpb.Ping]("b", "silent").Call[*testpb.Ping](context.Background(), a, &testpb.Ping{})
			failed <- err
		}()
		<-called
		c.Stop("a")
		if err := <-failed; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("got %v", err)
		}
	})
}

// So does a call still waiting on a process of the node that outlives Stop,
// taken or still queued. A call made after Stop goes on as before: a process
// gone is ErrNoProc, and one still running may answer it.
func TestStopFailsLocalCallsStillWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		if err != nil {
			t.Fatal(err)
		}
		called, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		stuck, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			close(called)
			<-release // ignores Stop
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		// Receive still returns what is queued once the process is told to exit.
		lingers, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					select {
					case <-release:
						return nil
					case <-time.After(time.Millisecond):
					}
					continue
				}
				_ = m.Reply(m.Body, nil)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		failed := make(chan error, 2)
		call := func() {
			_, err := stuck.Call[*testpb.Ping](context.Background(), n, &testpb.Ping{})
			failed <- err
		}
		go call()
		<-called
		go call() // stays queued
		eventually(t, "the second call to be queued", func() bool {
			info, _ := n.Process(stuck.PID())
			return info.Mailbox.Depth == 1
		})
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if err := n.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stop: %v", err)
		}
		for range 2 { // taken, and queued
			if err := <-failed; !errors.Is(err, proc.ErrNodeStopped) {
				t.Fatalf("got %v", err)
			}
		}
		if _, err := proc.Named[*testpb.Ping]("a", "nobody").Call[*testpb.Ping](context.Background(), n, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("after stop, no process: %v", err)
		}
		if resp, err := lingers.Call[*testpb.Ping](context.Background(), n, &testpb.Ping{N: 42}); err != nil || resp.GetN() != 42 {
			t.Fatalf("after stop, a process still running: %v, %v", resp, err)
		}
	})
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

// MaxMessageSize is at least 64 KiB.
func TestMaxMessageSizeIsAtLeast64KiB(t *testing.T) {
	for size, ok := range map[int]bool{64<<10 - 1: false, 64 << 10: true} {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, MaxMessageSize: size})
		if (err == nil) != ok {
			t.Fatalf("MaxMessageSize %d: %v", size, err)
		}
		if n != nil {
			_ = n.Stop(context.Background())
		}
	}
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

// Stop waits for a link a peer opened to be announced: no hook runs once it
// has returned.
func TestStopWaitsForAnInboundLinkUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{up: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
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
		h.up.open()
		if err := <-stopped; err != nil {
			t.Fatal(err)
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

// A dial that waits for the end of the peer's last session to be carried out
// gives up when the node stops; Stop waits for that end, its OnLinkDown
// run.
func TestStopEndsADialWaitingForTheLastSessionsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{down: newGate(t)}
		defer h.down.open()
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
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
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(context.Background()) }()
		if err := <-sent; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("send: %v", err)
		}
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("Stop returned while the session's end ran OnLinkDown: %v", err)
		default:
		}
		h.down.open()
		if err := <-stopped; err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})
}

// Stop does not wait on a dial that waits for a teardown of the peer's
// links: the dial gives up, as the node has stopped. Stop waits for the
// teardown, whose OnLinkDown holds the test's own Disconnect goroutine.
func TestStopEndsADialWaitingOnATeardown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := proc.Named[*testpb.Ping]("a", "x").Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		go a.Disconnect("b")
		<-h.down.entered
		synctest.Wait()
		sent := make(chan error, 1)
		go func() { sent <- toB.Send(t.Context(), a, &testpb.Ping{}) }()
		synctest.Wait()
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(context.Background()) }()
		if err := <-sent; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("the dial's send: %v", err)
		}
		synctest.Wait()
		select {
		case err := <-stopped:
			t.Fatalf("Stop returned while the teardown ran OnLinkDown: %v", err)
		default:
		}
		h.down.open()
		if err := <-stopped; err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})
}

// Stopped stays open until the first Stop returns, while that Stop waits
// for a process too, and is closed once it has returned, nil or not.
// Guards I40.
func TestStoppedClosesOnceStopReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		release := make(chan struct{})
		_, _ = a.Spawn(func(p *proc.Process[proto.Message]) error {
			<-p.Context().Done()
			<-release
			return nil
		})
		synctest.Wait()
		closed := func(n *proc.Node) bool {
			select {
			case <-n.Stopped():
				return true
			default:
				return false
			}
		}
		if closed(a) {
			t.Fatal("Stopped closed before Stop")
		}
		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan error, 1)
		go func() { stopped <- a.Stop(ctx) }()
		synctest.Wait()
		if closed(a) {
			t.Fatal("Stopped closed while Stop waits for a process")
		}
		cancel()
		if err := <-stopped; err == nil {
			t.Fatal("Stop returned nil with a process running")
		}
		if !closed(a) {
			t.Fatal("Stopped open once a Stop cut short has returned")
		}
		close(release)

		b := c.Node("b")
		if err := b.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !closed(b) {
			t.Fatal("Stopped open once Stop has returned nil")
		}
	})
}
