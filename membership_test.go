package proc_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

type fakeMembership struct {
	events  chan proc.MemberEvent
	err     error
	watches []context.Context // each Watch's ctx
}

func (f *fakeMembership) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	f.watches = append(f.watches, ctx)
	if f.err != nil {
		return nil, f.err
	}
	out := make(chan proc.MemberEvent)
	go func() {
		defer close(out)
		for {
			select {
			case ev := <-f.events:
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// flush returns once a has handled the events sent to m before it: the
// second of two events is taken only once the one before them is handled.
func flush(m *fakeMembership) {
	for range 2 {
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "zzz"}}
	}
}

func TestMembershipDropsLinks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Membership = m
			}
		})}, "a", "b", "c")
		a, b := c.Node("a"), c.Node("b")
		w, ch := watcher(t, a)
		silent, _ := b.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		w.Monitor(silent)
		if _, err := spawnEcho(t, b).Call[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		inc := b.ID().Incarnation

		// Events that settle nothing: about this node, about a node a has no
		// link to, about another incarnation of b going away, about the one a
		// links with, or an older one, being up.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "a", Incarnation: a.ID().Incarnation}}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "zzz", Incarnation: 9}}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: inc + 100}}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: inc}, Up: true}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: inc - 1}, Up: true}
		time.Sleep(20 * time.Millisecond)
		if len(peersOf(a)) != 1 {
			t.Fatalf("links dropped: %v", peersOf(a))
		}

		// b leaves the cluster: its links go, and with them the monitor.
		callErr := make(chan error, 1)
		go func() { _, err := silent.Call[*testpb.Pong](context.Background(), a, &testpb.Ping{}); callErr <- err }()
		time.Sleep(20 * time.Millisecond)
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: inc}}
		if d := recv(t, ch).Down; d == nil || d.Reason != proc.ReasonNoConnection {
			t.Fatalf("got %+v", d)
		}
		if err := <-callErr; !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "left the cluster") {
			t.Fatalf("pending call: %v", err)
		}

		// b is seen again as a new incarnation while a still links to the old one.
		if _, err := spawnEcho(t, b).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: inc + 1}, Up: true}
		waitNoPeer(t, a, "b")
		// The b a linked with is now an old incarnation.
		if _, err := spawnEcho(t, b).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("b#%d is an old incarnation", inc)) {
			t.Fatalf("a calls the old b: %v", err)
		}

		// A peer a only hears from (an inbound link, no outbound) leaves too.
		cn := c.Node("c")
		sink, got := collector(t, a)
		_ = sink.Send(t.Context(), cn, &testpb.Ping{})
		recv(t, got)
		// Incarnation 0: whichever it was.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "c"}}
		waitNoPeer(t, a, "c")
	})
}

// A Start whose Membership fails to watch fails, ending the ctx it gave
// Watch, and the next one tries again; one after a Start that succeeded does
// nothing.
func TestStartFailsAndRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("etcd down")
		down := &fakeMembership{err: boom, events: make(chan proc.MemberEvent)}
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: down})
		if err := n.Start(t.Context()); !errors.Is(err, boom) || !strings.Contains(err.Error(), "membership") {
			t.Fatalf("got %v", err)
		}
		if down.watches[0].Err() == nil {
			t.Fatal("the failed watch's ctx is not ended")
		}
		down.err = nil
		if err := n.Start(t.Context()); err != nil || n.Info().StartedAt.IsZero() {
			t.Fatalf("the retry: %v", err)
		}
		if err := n.Start(t.Context()); err != nil || len(down.watches) != 2 { // a second Start does nothing
			t.Fatalf("%v after %d watches", err, len(down.watches))
		}
		_ = n.Stop(t.Context())
	})
}

// membershipFunc adapts a function to proc.Membership.
type membershipFunc func(ctx context.Context) (<-chan proc.MemberEvent, error)

func (f membershipFunc) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	return f(ctx)
}

// Start after Stop refuses, whether or not a Start succeeded before.
func TestStartAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, started := range []bool{false, true} {
			n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
			if started {
				if err := n.Start(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			_ = n.Stop(t.Context())
			if err := n.Start(t.Context()); !errors.Is(err, proc.ErrNodeStopped) {
				t.Fatalf("started %v: got %v", started, err)
			}
		}
	})
}

func TestFirstStartWithItsContextDone(t *testing.T) {
	n := lone(t, proc.Config{})
	done, cancel := context.WithCancelCause(t.Context())
	want := errors.New("too late")
	cancel(want)
	if err := n.Start(done); !errors.Is(err, want) || !n.Info().StartedAt.IsZero() {
		t.Fatalf("Start: %v, started at %v", err, n.Info().StartedAt)
	}
	if err := n.Start(t.Context()); err != nil || n.Info().StartedAt.IsZero() {
		t.Fatalf("retry: %v, started at %v", err, n.Info().StartedAt)
	}
}

// A Start after one that succeeded does nothing, even with its ctx done: it
// takes the free slot rather than pick at random between the two. Repeated,
// since a select of both would succeed half the time.
func TestStartAgainWithItsContextDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		done, cancel := context.WithCancel(t.Context())
		cancel()
		for range 64 {
			if err := n.Start(done); err != nil {
				t.Fatalf("a Start after one that succeeded: %v", err)
			}
		}
		if err := n.Stop(t.Context()); err != nil {
			t.Error(err)
		}
	})
}

// A Start that waits for another one in progress gives up when its own ctx
// ends, and the one in progress goes on; one whose ctx lasts waits for it,
// and then finds the node started.
func TestAWaitingStartGivesUpWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		events := make(chan proc.MemberEvent)
		held := membershipFunc(func(context.Context) (<-chan proc.MemberEvent, error) {
			<-release
			return events, nil
		})
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: held})
		first, patient := make(chan error, 1), make(chan error, 1)
		go func() { first <- n.Start(t.Context()) }()
		synctest.Wait() // the first Start waits in Watch
		go func() { patient <- n.Start(t.Context()) }()
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := n.Start(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the waiting Start: %v", err)
		}
		close(release)
		if err := <-first; err != nil {
			t.Fatal(err)
		}
		if err := <-patient; err != nil {
			t.Fatal(err)
		}
		close(events)
		_ = n.Stop(t.Context())
	})
}

// Start's ctx bounds Membership.Watch: a Watch that returns only after it
// ended fails Start, and its watch is stopped; what it still reports is
// drained to its end, and runs no hook.
// Guards I25.
func TestStartBoundsTheWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var watching context.Context
		drained := make(chan struct{})
		slow := membershipFunc(func(ctx context.Context) (<-chan proc.MemberEvent, error) {
			watching = ctx
			<-ctx.Done() // ended by Start's deadline
			out := make(chan proc.MemberEvent)
			go func() {
				defer close(drained)
				out <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "x", Incarnation: 1}}
				out <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "y", Incarnation: 1}}
				close(out)
			}()
			return out, nil
		})
		h := &countingHooks{}
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: slow, Hooks: []proc.Hooks{h.hooks()}})
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := n.Start(ctx); !errors.Is(err, context.DeadlineExceeded) || watching.Err() == nil {
			t.Fatalf("got %v", err)
		}
		synctest.Wait()
		if h.memberUps.Load() != 0 || len(n.Members()) != 0 {
			t.Fatalf("a watch given up: %d member hooks, members %v", h.memberUps.Load(), n.Members())
		}
		select {
		case <-drained:
		default:
			t.Fatal("a watch given up is not drained to its end")
		}
		stopCtx, stopCancel := context.WithTimeout(t.Context(), time.Second)
		defer stopCancel()
		if err := n.Stop(stopCtx); err != nil { // nothing to wait for
			t.Fatal(err)
		}
	})
}

// lateMembership reports x up, and once its ctx is done reports it down
// after a while, then closes its channel: a store whose watch ends on its
// own time.
type lateMembership struct{ after time.Duration }

func (l lateMembership) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	out := make(chan proc.MemberEvent)
	go func() {
		defer close(out)
		out <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "x", Incarnation: 1}}
		<-ctx.Done()
		time.Sleep(l.after)
		out <- proc.MemberEvent{Member: proc.Member{Name: "x"}}
	}()
	return out, nil
}

// stopOrderHooks notes a member hook that ran after Stop returned.
type stopOrderHooks struct {
	stopped   atomic.Bool
	downs     atomic.Int64
	afterStop atomic.Bool
}

// hooks are its methods, as Hooks.
func (h *stopOrderHooks) hooks() proc.Hooks { return proc.Hooks{OnMemberDown: h.OnMemberDown} }

func (h *stopOrderHooks) OnMemberDown(proc.Member) {
	h.downs.Add(1)
	if h.stopped.Load() {
		h.afterStop.Store(true)
	}
}

// Stop waits for the Membership's watch to end, so no member hook comes
// once it has returned; a watch that keeps going holds Stop until its ctx.
// Guards I11.
func TestStopWaitsForTheMembershipWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &stopOrderHooks{}
		start := func(after time.Duration) *proc.Node {
			n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: lateMembership{after}, Hooks: []proc.Hooks{h.hooks()}})
			if err != nil {
				t.Fatal(err)
			}
			if err := n.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			return n
		}
		n := start(10 * time.Millisecond)
		if err := n.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		h.stopped.Store(true)
		if h.downs.Load() != 1 || h.afterStop.Load() {
			t.Fatalf("downs %d, after Stop %v", h.downs.Load(), h.afterStop.Load())
		}
		h.stopped.Store(false)
		n = start(time.Minute)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := n.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a watch that goes on: %v", err)
		}
		time.Sleep(2 * time.Minute) // the watch ends on its own time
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

// linkDowns records the peers whose sessions ended.
type linkDowns struct {
	mu    sync.Mutex
	peers []string
}

// hooks are its methods, as Hooks.
func (h *linkDowns) hooks() proc.Hooks { return proc.Hooks{OnLinkDown: h.OnLinkDown} }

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
				cfg.Membership, cfg.Hooks = m, []proc.Hooks{h.hooks()}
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
		if err := sink.Send(t.Context(), cn, &testpb.Ping{}); err != nil {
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
		if err := sink.Send(t.Context(), w.start("b", 1), &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "b", Incarnation: 2}}
		waitNoPeer(t, a, "b")
		if err := sink.Send(t.Context(), w.start("b", 2), &testpb.Ping{}); err != nil {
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
