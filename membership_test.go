package proc_test

import (
	"context"
	"errors"
	"fmt"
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
	events chan proc.MemberEvent
	err    error
}

func (f *fakeMembership) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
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
		if len(a.Peers()) != 1 {
			t.Fatalf("links dropped: %v", a.Peers())
		}

		// b leaves the cluster: its links go, and with them the monitor.
		callErr := make(chan error, 1)
		go func() { _, err := a.CallTo[*testpb.Pong](context.Background(), silent, &testpb.Ping{}); callErr <- err }()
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
		_ = cn.SendTo(t.Context(), sink, &testpb.Ping{})
		recv(t, got)
		// Incarnation 0: whichever it was.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "c"}}
		waitNoPeer(t, a, "c")
	})
}

// A Start whose Membership fails to watch fails, and the next one tries
// again; one after a Start that succeeded does nothing.
func TestStartFailsAndRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("etcd down")
		down := &fakeMembership{err: boom, events: make(chan proc.MemberEvent)}
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: down})
		if err := n.Start(t.Context()); !errors.Is(err, boom) || !strings.Contains(err.Error(), "membership") {
			t.Fatalf("got %v", err)
		}
		down.err = nil
		if err := n.Start(t.Context()); err != nil || n.Info().StartedAt.IsZero() {
			t.Fatalf("the retry: %v", err)
		}
		if err := n.Start(t.Context()); err != nil { // a second Start does nothing
			t.Fatal(err)
		}
		_ = n.Stop(t.Context())
	})
}

// membershipFunc adapts a function to proc.Membership.
type membershipFunc func(ctx context.Context) (<-chan proc.MemberEvent, error)

func (f membershipFunc) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	return f(ctx)
}

// Start after Stop refuses.
func TestStartAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
		_ = n.Stop(t.Context())
		if err := n.Start(t.Context()); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("got %v", err)
		}
	})
}

// Start's ctx bounds Membership.Watch: a Watch that returns only after it
// ended fails Start, and its watch is stopped; what it still reports is
// drained, and runs no hook.
// Guards I25.
func TestStartBoundsTheWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var watching context.Context
		slow := membershipFunc(func(ctx context.Context) (<-chan proc.MemberEvent, error) {
			watching = ctx
			<-ctx.Done() // ended by Start's deadline
			out := make(chan proc.MemberEvent)
			go func() {
				out <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "x", Incarnation: 1}}
				close(out)
			}()
			return out, nil
		})
		h := &countingHooks{}
		n, _ := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: slow, Hooks: h})
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := n.Start(ctx); !errors.Is(err, context.DeadlineExceeded) || watching.Err() == nil {
			t.Fatalf("got %v", err)
		}
		synctest.Wait()
		if h.memberUps.Load() != 0 || len(n.Members()) != 0 {
			t.Fatalf("a watch given up: %d member hooks, members %v", h.memberUps.Load(), n.Members())
		}
	})
}

// A StaticMembership reports each node of its map up, as whichever
// incarnation it is, and none leaving: Members lists them all, c that never
// started among them, and goes on listing a peer that restarts as it was,
// while links with the new one go in. Each Watch, as a Start retried
// makes, reports them all, and ends with its ctx, as Stop needs.
func TestStaticMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		static := proc.StaticMembership{"c": "addr-c", "b": "addr-b", "a": "addr-a"}
		h := &memberHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			cfg.Membership = static
			if name == "a" {
				cfg.Hooks = h
			}
		})}, "a", "b")
		a := c.Node("a")
		members := func() string {
			t.Helper()
			synctest.Wait()
			var out []string
			for _, m := range a.Members() {
				out = append(out, fmt.Sprintf("%s#%d@%s", m.Name, m.Incarnation, m.Addr))
			}
			return strings.Join(out, " ")
		}
		const all = "a#0@addr-a b#0@addr-b c#0@addr-c"
		if got := members(); got != all {
			t.Fatalf("members %q", got)
		}
		if _, err := spawnEcho(t, c.Node("b")).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		c.Kill("b")
		if _, err := spawnEcho(t, c.Restart("b")).Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatalf("the restarted b: %v", err)
		}
		got := members()
		h.mu.Lock()
		heard := strings.Join(h.log, ", ")
		h.mu.Unlock()
		if got != all || heard != "up a#0map[], up b#0map[], up c#0map[]" {
			t.Fatalf("after b restarted: members %q, member hooks %q", got, heard)
		}

		for range 2 {
			watching, cancel := context.WithCancel(t.Context())
			events, err := static.Watch(watching)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for range len(static) {
				if ev := <-events; ev.Up && ev.Member.Incarnation == 0 && ev.Member.Addr == static[ev.Member.Name] {
					names = append(names, ev.Member.Name)
				}
			}
			cancel()
			if _, open := <-events; open || strings.Join(names, " ") != "a b c" {
				t.Fatalf("reported %v up, open after its ctx %v", names, open)
			}
		}
	})
}

func TestMembershipIsTheConfigs(t *testing.T) {
	m := &fakeMembership{}
	with, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: m})
	if err != nil {
		t.Fatal(err)
	}
	without, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "b", Resolver: proc.StaticResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	if with.Membership() != m || without.Membership() != nil {
		t.Fatalf("%v %v", with.Membership(), without.Membership())
	}
}

// Members is what Membership reports up, with the Metadata reported for
// each member: a newer incarnation replaces an older one, which is not let
// back, and a member goes when its incarnation, or whichever, is reported
// down.
// Guards I20.
func TestMembers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			cfg.Membership = m
		})}, "a")
		a := c.Node("a")
		members := func() string {
			var out []string
			for _, mb := range a.Members() {
				out = append(out, fmt.Sprintf("%s#%d%v", mb.Name, mb.Incarnation, mb.Metadata))
			}
			return strings.Join(out, " ")
		}
		up := func(name string, inc uint64, version string) {
			m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: name, Incarnation: inc, Metadata: map[string]string{"version": version}}}
		}
		down := func(name string, inc uint64) {
			m.events <- proc.MemberEvent{Member: proc.Member{Name: name, Incarnation: inc}}
		}
		check := func(want string) {
			t.Helper()
			flush(m) // a down event for zzz, which a never had
			if got := members(); got != want {
				t.Fatalf("members %q, want %q", got, want)
			}
		}

		up("a", a.ID().Incarnation, "2")
		up("x", 5, "1")
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] x#5map[version:1]")
		up("x", 4, "0") // older: not let back
		up("x", 6, "2")
		down("x", 5) // not the one kept
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] x#6map[version:2]")
		down("x", 0) // whichever
		up("y", 0, "3")
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] y#0map[version:3]")
		// One whose text could not be a node's own is left out, never listed
		// with it changed.
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "q\xff"}}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "r", Addr: "\xff"}}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "s", Metadata: map[string]string{"k": "\xff"}}}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "t", Metadata: map[string]string{"k": strings.Repeat("v", 16<<10+1)}}}
		m.events <- proc.MemberEvent{Up: true}
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] y#0map[version:3]")
		// A newer incarnation that cannot be listed replaces the one kept all
		// the same: the older is gone, and listed no more.
		up("w", 1, "1")
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "w", Incarnation: 1, Metadata: map[string]string{"k": "\xff"}}}
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] w#1map[version:1] y#0map[version:3]")
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "w", Incarnation: 2, Metadata: map[string]string{"k": "\xff"}}}
		check("a#" + fmt.Sprint(a.ID().Incarnation) + "map[version:2] y#0map[version:3]")
	})
}

// A node without a Membership lists no members.
func TestNoMembersWithoutMembership(t *testing.T) {
	n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	if len(n.Members()) != 0 {
		t.Fatalf("members without Membership: %v", n.Members())
	}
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
	proc.NopHooks
	stopped   atomic.Bool
	downs     atomic.Int64
	afterStop atomic.Bool
}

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
			n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Membership: lateMembership{after}, Hooks: h})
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

// memberHooks records the members the node announces listed and unlisted.
type memberHooks struct {
	proc.NopHooks
	mu  sync.Mutex
	log []string
}

func (h *memberHooks) OnMemberUp(m proc.Member)   { h.note("up", m) }
func (h *memberHooks) OnMemberDown(m proc.Member) { h.note("down", m) }

func (h *memberHooks) note(what string, m proc.Member) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.log = append(h.log, memberText(what, m))
}

func memberText(what string, m proc.Member) string {
	return fmt.Sprintf("%s %s#%d%v", what, m.Name, m.Incarnation, m.Metadata)
}

// The member hooks announce each change to Members once the node has
// applied it: a member listed, a newer incarnation of one, one unlisted as
// Members had it, this node among them. An event that changes nothing, an
// older incarnation reported up say, announces nothing.
// Guards I32.
func TestMemberHooks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &memberHooks{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{
			proctest.WithHooks(h),
			proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Membership = m }),
		}, "a")
		a := c.Node("a")
		up := func(name string, inc uint64, version string) {
			m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: name, Incarnation: inc, Metadata: map[string]string{"version": version}}}
		}
		down := func(name string, inc uint64) {
			m.events <- proc.MemberEvent{Member: proc.Member{Name: name, Incarnation: inc}}
		}
		self := a.ID().Incarnation
		up("a", self, "2")
		up("x", 5, "1")
		up("x", 4, "0") // older: not listed, nothing announced
		up("x", 6, "2")
		up("x", 6, "2") // reported again as it is: nothing
		up("x", 6, "3") // its metadata changed: listed changed
		down("x", 5)    // not the one kept
		down("x", 0)    // whichever: the one kept goes
		up("w", 1, "1")
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "w", Incarnation: 2, Metadata: map[string]string{"k": "\xff"}}} // unlisted, and newer
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "q\xff"}}                                                       // never listed
		flush(m)
		synctest.Wait()
		want := []string{
			memberText("up", proc.Member{Name: "a", Incarnation: self, Metadata: map[string]string{"version": "2"}}),
			memberText("up", proc.Member{Name: "x", Incarnation: 5, Metadata: map[string]string{"version": "1"}}),
			memberText("up", proc.Member{Name: "x", Incarnation: 6, Metadata: map[string]string{"version": "2"}}),
			memberText("up", proc.Member{Name: "x", Incarnation: 6, Metadata: map[string]string{"version": "3"}}),
			memberText("down", proc.Member{Name: "x", Incarnation: 6, Metadata: map[string]string{"version": "3"}}),
			memberText("up", proc.Member{Name: "w", Incarnation: 1, Metadata: map[string]string{"version": "1"}}),
			memberText("down", proc.Member{Name: "w", Incarnation: 1, Metadata: map[string]string{"version": "1"}}),
		}
		h.mu.Lock()
		got := strings.Join(h.log, "\n")
		h.mu.Unlock()
		if got != strings.Join(want, "\n") {
			t.Fatalf("hooks:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
		}
	})
}
