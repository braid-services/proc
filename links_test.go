package proc_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// observed is a process that forwards what it receives, and whose own exit
// reason the returned function waits for.
func observed(t *testing.T, n *proc.Node) (*proc.Process[proto.Message], <-chan proc.Msg[proto.Message], func() string) {
	t.Helper()
	p, ch := watcher(t, n)
	obs, downs := watcher(t, n)
	ref := obs.Monitor(p.PID())
	return p, ch, func() string {
		t.Helper()
		m := recv(t, downs)
		if m.Down == nil || m.Down.Ref != ref {
			t.Fatalf("not the Down of %v: %+v", p.PID(), m)
		}
		return m.Down.Reason
	}
}

// A process linked to another exits when it does, with its reason, however
// it exits: normally, with an error, or asked to.
// Guards I31.
func TestLinkEndsTheLinker(t *testing.T) {
	type ender = func(t *testing.T, a *proc.Node, e proc.Addr[*testpb.Ping])
	for _, tc := range []struct {
		name, reason string
		end          ender
	}{
		{"normal", proc.ReasonNormal, func(t *testing.T, a *proc.Node, e proc.Addr[*testpb.Ping]) {
			_ = e.Send(ctx(t), a, &testpb.Ping{N: 0})
		}},
		{"error", "boom", func(t *testing.T, a *proc.Node, e proc.Addr[*testpb.Ping]) {
			_ = e.Send(ctx(t), a, &testpb.Ping{N: -100})
		}},
		{"exit", "closing", func(t *testing.T, a *proc.Node, e proc.Addr[*testpb.Ping]) { _ = a.Exit(ctx(t), e, "closing") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a := proctest.New(t, "a").Node("a")
				target := spawnEcho(t, a)
				p, _, reason := observed(t, a)
				p.Link(target)
				tc.end(t, a, target)
				if got := reason(); got != tc.reason {
					t.Fatalf("linker exited with %q, want %q", got, tc.reason)
				}
			})
		})
	}
}

// A link is one way: the linker's exit leaves its target alone.
func TestLinkIsOneWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		target := spawnEcho(t, a)
		p, _, reason := observed(t, a)
		p.Link(target)
		_ = a.Exit(ctx(t), p.PID(), "bye")
		if got := reason(); got != "bye" {
			t.Fatal(got)
		}
		if resp, err := target.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil || resp.GetN() != 2 {
			t.Fatalf("the target went with its linker: %v, %v", resp, err)
		}
	})
}

// A process that traps exits receives them, and carries on.
// Guards I31.
func TestTrapExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		target := spawnEcho(t, a)
		p, ch := watcher(t, a)
		p.SetTrapExit(true)
		if !p.Parent().IsZero() {
			t.Fatal("a parent for a process Node.Spawn started")
		}
		p.Link(target)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: -100})
		m := recv(t, ch)
		if m.Exited == nil || m.From != target.PID() || *m.Exited != (proc.Exited{PID: target.PID(), Reason: "boom"}) {
			t.Fatalf("got %+v", m)
		}
		info, alive := a.Process(p.PID())
		if !alive || info.Links != 0 || !info.TrapExit {
			t.Fatalf("after the Exited: alive %v, %+v", alive, info)
		}
		// A request to exit is not trapped.
		_ = a.Exit(ctx(t), p.PID(), "closing")
		eventually(t, "the trapping process exits", func() bool { _, alive := a.Process(p.PID()); return !alive })
	})
}

// A link to a process that does not exist ends the linker with noproc; by
// name, the Exit names what was linked to.
// Guards I21.
func TestLinkToNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		p, _, reason := observed(t, a)
		gone := a.PID()
		gone.ID = 1 << 40
		p.Link(gone)
		if got := reason(); got != proc.ReasonNoProc {
			t.Fatal(got)
		}
		trap, ch := watcher(t, a)
		trap.SetTrapExit(true)
		trap.Link(proc.Name{Node: "a", Name: "nobody"})
		if m := recv(t, ch); m.Exited == nil || *m.Exited != (proc.Exited{PID: proc.PID{Node: "a"}, Name: "nobody", Reason: proc.ReasonNoProc}) {
			t.Fatalf("got %+v", m)
		}
	})
}

// A monitor or link of a target that names no node fires with noconnection
// without asking the Resolver for a node "": there is none to dial.
func TestNoNodeIsNeverResolved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var asked atomic.Int32
		n, err := proc.NewNode(proc.Config{Name: "a", Admit: proc.AdmitAll,
			Resolver: proc.ResolverFunc(func(context.Context, string) (string, error) {
				asked.Add(1)
				return "", errors.New("no address")
			})})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Stop(context.Background()) }()
		p, ch := watcher(t, n)
		p.Monitor(proc.Name{Name: "nobody"})
		if m := recv(t, ch); m.Down == nil || m.Down.Reason != proc.ReasonNoConnection {
			t.Fatalf("monitor: got %+v", m)
		}
		p.SetTrapExit(true)
		p.Link(proc.Name{Name: "nobody"})
		if m := recv(t, ch); m.Exited == nil || m.Exited.Reason != proc.ReasonNoConnection {
			t.Fatalf("link: got %+v", m)
		}
		if got := asked.Load(); got != 0 {
			t.Fatalf("the Resolver was asked %d times", got)
		}
	})
}

// A link to a target that names no node ends the linker as one whose node
// cannot be reached, with noconnection: an exit, never a Down.
func TestLinkToNoNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		p, _, reason := observed(t, a)
		p.Link(proc.Name{Name: "nobody"})
		if got := reason(); got != proc.ReasonNoConnection {
			t.Fatal(got)
		}
		trap, ch := watcher(t, a)
		trap.SetTrapExit(true)
		trap.Link(proc.Name{Name: "nobody"})
		if m := recv(t, ch); m.Exited == nil || m.Exited.Reason != proc.ReasonNoConnection {
			t.Fatalf("got %+v", m)
		}
	})
}

// A link by name follows the process that holds the name when it is linked.
func TestLinkByName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		target := spawnEcho(t, a, proc.WithName("echo"))
		p, ch := watcher(t, a)
		p.SetTrapExit(true)
		p.Link(proc.Named[*testpb.Ping]("a", "echo"))
		waitWatchers(t, a, target.PID(), 1)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: 0})
		if m := recv(t, ch); m.Exited == nil || *m.Exited != (proc.Exited{PID: target.PID(), Name: "echo", Reason: proc.ReasonNormal}) {
			t.Fatalf("got %+v", m)
		}
	})
}

// Linking twice to a target is one link, linking to itself none; Unlink
// removes the link, after which the target's exit is nothing to the linker.
func TestLinkOnceAndUnlink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		target := spawnEcho(t, a)
		p, ch := watcher(t, a)
		p.SetTrapExit(true)
		p.Link(target)
		p.Link(target.PID())
		p.Link(p.PID())
		if info, _ := a.Process(p.PID()); info.Links != 1 {
			t.Fatalf("links %d", info.Links)
		}
		waitWatchers(t, a, target.PID(), 1)
		p.Unlink(p.PID())                         // not linked: nothing
		p.Unlink(proc.Name{Node: "a", Name: "x"}) // nor by name
		p.Unlink(target)
		waitWatchers(t, a, target.PID(), 0)
		if info, _ := a.Process(p.PID()); info.Links != 0 {
			t.Fatalf("links %d", info.Links)
		}
		// The target knows of no link any more, so its exit sends none: what p
		// receives next is what the test sends it once the target is gone.
		obs, downs := watcher(t, a)
		obs.Monitor(target)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: -100})
		recv(t, downs)
		_ = proc.AddrOf[proto.Message](p.PID()).Send(ctx(t), a, &testpb.Pong{N: 7})
		if m := recv(t, ch); m.Body == nil {
			t.Fatalf("an Exited after Unlink: %+v", m)
		}
	})
}

// Across nodes a link is the same: the target's reason, or noconnection when
// its node cannot be reached, now or later.
// Guards I31.
func TestLinkAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		target := spawnEcho(t, b)
		p, _, reason := observed(t, a)
		p.Link(target)
		waitWatchers(t, b, target.PID(), 1)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: -100})
		if got := reason(); got != "boom" {
			t.Fatal(got)
		}

		target = spawnEcho(t, b)
		trap, ch := watcher(t, a)
		trap.SetTrapExit(true)
		trap.Link(target)
		waitWatchers(t, b, target.PID(), 1)
		c.Partition("a", "b")
		if m := recv(t, ch); m.Exited == nil || *m.Exited != (proc.Exited{PID: target.PID(), Reason: proc.ReasonNoConnection}) {
			t.Fatalf("got %+v", m)
		}
		// b dropped the link too: it cannot deliver an exit to a.
		waitWatchers(t, b, target.PID(), 0)
		trap.Link(proc.Name{Node: "nowhere", Name: "x"})
		if m := recv(t, ch); m.Exited == nil || m.Exited.Reason != proc.ReasonNoConnection || m.Exited.Name != "x" {
			t.Fatalf("got %+v", m)
		}
	})
}

// LinkParent and LinkChild link a child and its parent before the child runs.
// Guards I31.
func TestSpawnLinks(t *testing.T) {
	t.Run("parent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { // the child goes with its parent
			a := proctest.New(t, "a").Node("a")
			p, _ := watcher(t, a)
			child, err := p.Spawn(echo, proc.LinkParent())
			if err != nil {
				t.Fatal(err)
			}
			obs, downs := watcher(t, a)
			obs.Monitor(child)
			if info, _ := a.Process(child.PID()); info.Links != 1 || info.Parent != p.PID() {
				t.Fatalf("%+v", info)
			}
			_ = a.Exit(ctx(t), p.PID(), "bye")
			if m := recv(t, downs); m.Down == nil || m.Down.Reason != "bye" {
				t.Fatalf("got %+v", m)
			}
		})
	})

	t.Run("child", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { // the parent goes with its child, however soon it exits
			a := proctest.New(t, "a").Node("a")
			p, _, reason := observed(t, a)
			if _, err := p.Spawn(func(*proc.Process[*testpb.Ping]) error { return errors.New("boom") }, proc.LinkChild()); err != nil {
				t.Fatal(err)
			}
			if got := reason(); got != "boom" {
				t.Fatal(got)
			}
			trap, ch := watcher(t, a)
			trap.SetTrapExit(true)
			for range 20 { // never noproc: the link is there before the child runs
				child, err := trap.Spawn(func(*proc.Process[*testpb.Ping]) error { return errors.New("boom") }, proc.LinkChild())
				if err != nil {
					t.Fatal(err)
				}
				if m := recv(t, ch); m.Exited == nil || *m.Exited != (proc.Exited{PID: child.PID(), Reason: "boom"}) {
					t.Fatalf("got %+v", m)
				}
			}
		})
	})

	t.Run("both ways", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { // Erlang's spawn_link, with a monitor as well
			a := proctest.New(t, "a").Node("a")
			p, ch := watcher(t, a)
			p.SetTrapExit(true)
			child, ref, err := p.SpawnMonitor(echo, proc.LinkParent(), proc.LinkChild())
			if err != nil {
				t.Fatal(err)
			}
			if info, _ := a.Process(p.PID()); info.Links != 1 || info.Monitors != 1 || info.Watchers != 1 {
				t.Fatalf("parent %+v", info)
			}
			_ = child.Send(ctx(t), a, &testpb.Ping{N: -100})
			var down, exit bool
			for range 2 {
				switch m := recv(t, ch); {
				case m.Down != nil && m.Down.Ref == ref && m.Down.Reason == "boom":
					down = true
				case m.Exited != nil && m.Exited.PID == child.PID() && m.Exited.Reason == "boom":
					exit = true
				default:
					t.Fatalf("got %+v", m)
				}
			}
			if !down || !exit {
				t.Fatal("missing the Down or the Exited")
			}
			if info, _ := a.Process(p.PID()); info.Links != 0 || info.Monitors != 0 {
				t.Fatalf("parent after %+v", info)
			}
			waitWatchers(t, a, p.PID(), 0) // the child's exit unlinks it from the parent
		})
	})

	t.Run("no parent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := proctest.New(t, "a").Node("a")
			for _, opt := range []proc.SpawnOption{proc.LinkParent(), proc.LinkChild()} {
				if _, err := a.Spawn(echo, opt); err == nil {
					t.Fatal("Node.Spawn linked to no parent")
				}
			}
		})
	})
}

// Across nodes, a link by name reports the process that held the name; a
// link to no process, or to a stale incarnation, is noproc; and a node that
// stops gracefully ends its linkers with shutdown.
func TestLinkAcrossNodesByNameAndToNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		target := spawnEcho(t, b, proc.WithName("echo"))
		p, ch := watcher(t, a)
		p.SetTrapExit(true)
		p.Link(proc.Name{Node: "b", Name: "echo"})
		waitWatchers(t, b, target.PID(), 1)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: 0})
		if m := recv(t, ch); m.Exited == nil || *m.Exited != (proc.Exited{PID: target.PID(), Name: "echo", Reason: proc.ReasonNormal}) {
			t.Fatalf("by name: %+v", m)
		}
		stale := b.PID()
		stale.Incarnation--
		stale.ID = target.PID().ID
		for _, tc := range []struct {
			to   proc.Target
			want proc.Exited
		}{
			{target.PID(), proc.Exited{PID: target.PID(), Reason: proc.ReasonNoProc}}, // gone
			{stale, proc.Exited{PID: stale, Reason: proc.ReasonNoProc}},
			{proc.Name{Node: "b", Name: "echo"}, proc.Exited{PID: proc.PID{Node: "b"}, Name: "echo", Reason: proc.ReasonNoProc}},
		} {
			p.Link(tc.to)
			if m := recv(t, ch); m.Exited == nil || *m.Exited != tc.want {
				t.Fatalf("%v: %+v", tc.to, m)
			}
		}

		target = spawnEcho(t, b)
		linker, _, reason := observed(t, a)
		linker.Link(target)
		waitWatchers(t, b, target.PID(), 1)
		c.Stop("b")
		if got := reason(); got != proc.ReasonShutdown {
			t.Fatal(got)
		}
	})
}

// Trapping takes effect for the exits that come after it changes.
func TestTrapExitToggles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		p, ch, reason := observed(t, a)
		p.SetTrapExit(true)
		first, second := spawnEcho(t, a), spawnEcho(t, a)
		p.Link(first)
		p.Link(second)
		_ = first.Send(ctx(t), a, &testpb.Ping{N: 0})
		if m := recv(t, ch); m.Exited == nil || m.Exited.PID != first.PID() {
			t.Fatalf("trapping: %+v", m)
		}
		p.SetTrapExit(false)
		_ = second.Send(ctx(t), a, &testpb.Ping{N: -100})
		if got := reason(); got != "boom" {
			t.Fatal(got)
		}
	})
}

type exitedHooks struct {
	seen chan proc.Exited
}

// hooks are its methods, as Hooks.
func (h exitedHooks) hooks() proc.Hooks { return proc.Hooks{OnReceive: h.OnReceive} }

func (h exitedHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	if r.Exited != nil {
		h.seen <- *r.Exited
	}
	return md, nil
}

// OnReceive sees an Exited as it sees a Down.
func TestOnReceiveSeesExited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := exitedHooks{seen: make(chan proc.Exited, 1)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a")
		a := c.Node("a")
		target := spawnEcho(t, a)
		p, _ := watcher(t, a)
		p.SetTrapExit(true)
		p.Link(target)
		_ = target.Send(ctx(t), a, &testpb.Ping{N: -100})
		if e := within(t, h.seen, "Exited"); e.PID != target.PID() || e.Reason != "boom" {
			t.Fatalf("got %+v", e)
		}
	})
}

// A process named x that links to x on another node links to that
// process: only x on its own node is itself.
func TestLinkToItsNameOnAnotherNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		other := spawnEcho(t, c.Node("b"), proc.WithName("x"))
		linked, got := make(chan struct{}), make(chan proc.Msg[proto.Message], 1)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(proc.Name{Node: "b", Name: "x"})
			close(linked)
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m
			return nil
		}, proc.WithName("x")); err != nil {
			t.Fatal(err)
		}
		<-linked
		if err := other.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil { // b's x exits
			t.Fatal(err)
		}
		if m := recv(t, got); m.Exited == nil || m.Exited.Reason != proc.ReasonNormal {
			t.Fatalf("%+v", m)
		}
	})
}

// Unlink takes the link to its target and leaves the others.
func TestUnlinkTakesOnlyItsTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		x, y := spawnEcho(t, a), spawnEcho(t, a)
		ready, got := make(chan struct{}), make(chan proc.Msg[proto.Message], 4)
		if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
			p.SetTrapExit(true)
			p.Link(x)
			p.Link(y)
			p.Unlink(x)
			close(ready)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- m
			}
		}); err != nil {
			t.Fatal(err)
		}
		<-ready
		for _, to := range []proc.Addr[*testpb.Ping]{x, y} {
			if err := to.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		if m := recv(t, got); m.Exited == nil || m.Exited.PID != y.PID() {
			t.Fatalf("%+v", m)
		}
	})
}

// Link and Unlink may be called from any goroutine: goroutines that link
// and unlink one target leave it with no watcher once the last Unlink has
// returned, though an Unlink may take back a link on its way to the target.
// Guards I31.
func TestLinkAndUnlinkFromManyGoroutinesLeaveNoWatcher(t *testing.T) {
	n := lone(t, proc.Config{})
	target := spawnEcho(t, n)
	p, _ := watcher(t, n)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10000 {
				p.Link(target)
				p.Unlink(target)
			}
		})
	}
	wg.Wait()
	p.Unlink(target)
	if info, _ := n.Process(p.PID()); info.Links != 0 {
		t.Fatalf("%d links left", info.Links)
	}
	if info, _ := n.Process(target.PID()); info.Watchers != 0 {
		t.Fatalf("the target has %d watchers once every link is gone", info.Watchers)
	}
}

// So do goroutines that link and unlink a process of a peer, once the peer
// has read everything sent to it.
// Guards I31.
func TestLinkAndUnlinkAcrossNodesFromManyGoroutinesLeaveNoWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		target := spawnEcho(t, c.Node("b"))
		p, _ := watcher(t, c.Node("a"))
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for range 1000 {
					p.Link(target)
					p.Unlink(target)
				}
			})
		}
		wg.Wait()
		p.Unlink(target)
		synctest.Wait()
		if info, _ := c.Node("b").Process(target.PID()); info.Watchers != 0 {
			t.Fatalf("the target has %d watchers once every link is gone", info.Watchers)
		}
	})
}
