package proc_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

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
				cfg.Hooks = []proc.Hooks{h.hooks()}
			}
		})}, "a", "b")
		a := c.Node("a")
		members := func() string {
			t.Helper()
			synctest.Wait()
			var out []string
			for _, m := range a.Members() {
				out = append(out, fmt.Sprintf("%s#%d", m.Name, m.Incarnation))
			}
			return strings.Join(out, " ")
		}
		const all = "a#0 b#0 c#0"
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
				if ev := <-events; ev.Up && ev.Member.Incarnation == 0 && ev.Member.Metadata == nil {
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
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "r", Metadata: map[string]string{"\xff": "v"}}}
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

// listed is a's members as name#incarnation.
func listed(a *proc.Node) string {
	var out []string
	for _, m := range a.Members() {
		out = append(out, fmt.Sprintf("%s#%d", m.Name, m.Incarnation))
	}
	return strings.Join(out, " ")
}

// Each event changes the member it names as Members has it: up as whichever
// incarnation, or reported up again with other metadata or as a newer one,
// it is listed anew, and reported again as it is, it is not; down as the
// incarnation listed, or up as whichever but unlistable, it is unlisted.
// This node's own record is not replaced by an older one.
func TestMembersFollowEachEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &memberHooks{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks()), proctest.WithConfig(func(_ string, cfg *proc.Config) {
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
		event(false, proc.Member{Name: "w", Incarnation: 1, Metadata: map[string]string{"k": "\xff"}})
		event(true, proc.Member{Name: "v", Incarnation: 3})
		event(true, proc.Member{Name: "v", Metadata: map[string]string{"k": "\xff"}})
		event(true, proc.Member{Name: "u", Incarnation: 1, Metadata: map[string]string{"zone": "p"}})
		event(true, proc.Member{Name: "u", Incarnation: 2, Metadata: map[string]string{"zone": "p"}})
		event(true, proc.Member{Name: "u", Incarnation: 2, Metadata: map[string]string{"zone": "q"}})
		event(true, proc.Member{Name: "u", Incarnation: 2, Metadata: map[string]string{"zone": "q"}})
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
			"up u#1map[zone:p]", "up u#2map[zone:p]", "up u#2map[zone:q]",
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
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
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

// A member reported up that cannot be listed is logged as left out; one
// listed, or one reported down, is not.
func TestAMemberLeftOutIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &logRecords{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		proctest.NewWith(t, []proctest.Option{
			proctest.WithLogger(slog.New(logs)),
			proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Membership = m }),
		}, "a")
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "x", Incarnation: 1}}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "q\xff"}}
		m.events <- proc.MemberEvent{Up: true, Member: proc.Member{Name: "r\xff"}}
		flush(m)
		if msgs := strings.Join(logs.messages(), "\n"); strings.Count(msgs, "left a member out") != 1 {
			t.Fatalf("logged:\n%s", msgs)
		}
	})
}

// memberHooks records the members the node announces listed and unlisted.
type memberHooks struct {
	mu  sync.Mutex
	log []string
}

// hooks are its methods, as Hooks.
func (h *memberHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnMemberUp: h.OnMemberUp, OnMemberDown: h.OnMemberDown,
	}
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
			proctest.WithHooks(h.hooks()),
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
