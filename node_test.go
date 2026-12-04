package proc_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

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
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a"}); err == nil {
			t.Fatal("resolver required")
		}
		if _, err := proc.NewNode(proc.Config{Name: "a", Resolver: proc.StaticResolver{}}); err == nil {
			t.Fatal("admit required")
		}
		if _, err := proc.NewNode(proc.Config{Name: "a", Admit: proc.AdmitAll, Resolver: proc.StaticResolver{}, DialTimeout: -time.Second}); err == nil {
			t.Fatal("a negative DialTimeout taken")
		}
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "\xff", Resolver: proc.StaticResolver{}}); err == nil {
			t.Fatal("a name that is not UTF-8")
		}
		if _, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, MaxMessageSize: 1 << 10}); err == nil {
			t.Fatal("MaxMessageSize below the least taken")
		}
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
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
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h)}, "a", "b")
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
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h)}, "a", "b")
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
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h)}, "a", "b")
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
