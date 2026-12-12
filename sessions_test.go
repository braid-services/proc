package proc_test

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Each end counts each session that ended once: b drops its link from a, a
// sees its link to b end, and the next link says how many ended, the same
// on both sides.
func TestEachEndedSessionCountsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		for range 2 {
			if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			b.Disconnect("a")
			synctest.Wait()
		}
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for _, n := range []*proc.Node{a, b} {
			if links := n.Info().Links; len(links) != 1 || links[0].Sessions != 2 {
				t.Fatalf("%s: %+v", n.ID().Name, links)
			}
		}
	})
}

// a's link to b ends with none from b: b is declared down, and b's next
// link goes in, and is announced, only once that end has been announced.
func TestTheNextSessionBeginsOnceTheLastOneEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		b.Disconnect("a")
		<-h.down.entered
		synctest.Wait()
		if err := proc.Named[*testpb.Ping]("a", "x").Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := h.ups.Load(); n != 1 {
			t.Fatalf("b's next session began before its last one's end was announced: %d link-ups", n)
		}
		h.down.open()
		synctest.Wait()
		if n := h.ups.Load(); n != 2 {
			t.Fatalf("%d link-ups once the last session's end was announced", n)
		}
	})
}

// b's link goes while its start is still announced: two changes to b's
// links under way. The first to end leaves the other, and b's next link
// waits for both.
func TestTwoChangesToAPeersLinksSettleOneByOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{up: newGate(t), down: newGate(t)}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		toA := proc.Named[*testpb.Ping]("a", "x")
		if err := toA.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		<-h.up.entered
		go a.Disconnect("b")
		synctest.Wait()
		h.up.open()
		<-h.down.entered
		synctest.Wait()
		if err := toA.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if n := h.ups.Load(); n != 1 {
			t.Fatalf("b's next session began while its last one was being torn down: %d link-ups", n)
		}
		h.down.open()
		synctest.Wait()
		if n := h.ups.Load(); n != 2 {
			t.Fatalf("%d link-ups once the last session's end was announced", n)
		}
	})
}

// a's Hello counts the sessions with b's incarnation that ended, as a
// counts them: more than b does, if b missed an end, and none for an
// incarnation a has not met.
func TestHelloCountsTheSessionsOfThePeersIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cc := wired(t, proc.Config{})
		first, hello := linkAs(t, cc, 2, 0)
		if hello.GetSession() != 0 {
			t.Fatalf("the first Hello counts %d", hello.GetSession())
		}
		first.end()
		synctest.Wait()
		if _, hello := linkAs(t, cc, 2, 0); hello.GetSession() != 1 {
			t.Fatalf("a's Hello to b#2, which missed an end, counts %d", hello.GetSession())
		}
		if _, hello := linkAs(t, cc, 3, 0); hello.GetSession() != 0 {
			t.Fatalf("a's Hello to b#3, new to it, counts %d", hello.GetSession())
		}
	})
}

// A new incarnation of b ends the old one's session as a restart, whatever
// count of ended sessions it brings.
func TestARestartEndsTheOldSessionAsOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{}
		_, cc := wired(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		linkAs(t, cc, 2, 0)
		linkAs(t, cc, 3, 5)
		synctest.Wait()
		if ended := h.ended(); len(ended) != 1 || ended[0] == nil || !strings.Contains(ended[0].Error(), "restarted as incarnation 3") {
			t.Fatalf("b#2's session ended with %v", ended)
		}
	})
}

// A link b gave up for its next one that comes in last, once that one has
// ended and a's link to b began the session after, ends nothing: a keeps its
// link to b, and b's next link goes in.
func TestALateLinkEndsNoLaterSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 2, Version: wireVersion, Session: 1}}), hold)
		late, hello := linkAs(t, cc, 2, 1) // held once its Hello is sent
		if hello.GetSession() != 1 {
			t.Fatalf("the late link's Hello counts %d", hello.GetSession())
		}
		next, _ := linkAs(t, cc, 2, 0)
		next.end()
		synctest.Wait()
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		release()
		if code := late.code(); code != codes.Aborted {
			t.Fatalf("the late link ended with %v", code)
		}
		synctest.Wait()
		if _, ok := outbound(a); !ok {
			t.Fatalf("refusing the late link took a's link to b: %+v", a.Info().Links)
		}
		linkAs(t, cc, 2, 1)
		synctest.Wait()
		if _, ok := inbound(a); !ok {
			t.Fatalf("b's next link did not go in: %+v", a.Info().Links)
		}
	})
}

// A link from a newer incarnation than the last link in, though that one
// came after it, goes in as the restart it is.
func TestALateLinkOfANewerIncarnationGoesIn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, proc.Config{}, hold)
		linkAs(t, cc, 3, 0)
		linkAs(t, cc, 2, 0)
		release()
		synctest.Wait()
		if l, ok := inbound(a); !ok || l.Peer.Incarnation != 3 {
			t.Fatalf("a's link from b: %+v", a.Info().Links)
		}
	})
}

// A late link from an incarnation replaced meanwhile is told it is old.
func TestALateLinkOfAReplacedIncarnationIsOld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hold, release := holdFirstLink()
		t.Cleanup(release)
		a, cc := wired(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 3, Version: wireVersion}}), hold)
		late, _ := linkAs(t, cc, 2, 0)
		linkAs(t, cc, 2, 0)
		if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil { // a reaches b#3
			t.Fatal(err)
		}
		release()
		if code := late.code(); code != codes.FailedPrecondition {
			t.Fatalf("the late link ended with %v", code)
		}
	})
}

// A count of ended sessions above MaxUint64/2, which no node reaches, is
// refused at the handshake either way, as malformed: counted on from, it
// would wrap.
//
// Guards I08.
func TestASessionCountNoNodeReachesIsRefused(t *testing.T) {
	const tooMany = math.MaxUint64/2 + 1
	t.Run("by a's server", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			if _, _, err := openLink(t, cc, 2, tooMany); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("a link counting %d ended sessions: %v", uint64(tooMany), err)
			}
			if links := a.Info().Links; len(links) != 0 {
				t.Fatalf("links %+v", links)
			}
		})
	})
	t.Run("by a's dial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := lone(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: wireVersion, Session: tooMany}}))
			if err := toB.Send(t.Context(), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) || !strings.Contains(err.Error(), "handshake") {
				t.Fatalf("a dial answered counting %d ended sessions: %v", uint64(tooMany), err)
			}
			if _, ok := outbound(a); ok {
				t.Fatalf("links %+v", a.Info().Links)
			}
		})
	})
}

// Counts of ended sessions travel in decimal, up to the largest a node
// takes, and incarnations up to the largest uint64.
func TestCountsTravelInDecimal(t *testing.T) {
	t.Run("to a", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a, cc := wired(t, proc.Config{})
			for _, session := range []uint64{10, math.MaxUint64 / 2} {
				if _, hello := linkAs(t, cc, 2, session); hello.GetSession() != session {
					t.Fatalf("b counts %d ended sessions, a's Hello %d", session, hello.GetSession())
				}
			}
			linkAs(t, cc, math.MaxUint64, 0)
			synctest.Wait()
			if l, ok := inbound(a); !ok || l.Peer.Incarnation != math.MaxUint64 {
				t.Fatalf("a's link from b: %+v", a.Info().Links)
			}
		})
	})
	t.Run("to a's dial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			a := lone(t, toPeer(t, &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: wireVersion, Session: math.MaxUint64 / 2}}))
			if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatalf("a dial answered counting %d ended sessions: %v", uint64(math.MaxUint64/2), err)
			}
		})
	})
	t.Run("from a", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := &peerServer{hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: wireVersion, Session: 12}, counts: make(chan string, 4), drop: make(chan struct{})}
			cfg := toPeer(t, b)
			cfg.DialBackoff = -1
			a := lone(t, cfg)
			if err := toB.Send(t.Context(), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			<-b.counts
			close(b.drop) // the 13th session ends
			synctest.Wait()
			_ = toB.Send(t.Context(), a, &testpb.Ping{})
			if count := <-b.counts; count != "13" {
				t.Fatalf("a's dial counts %q ended sessions", count)
			}
		})
	})
}

// A session the peer ends cleanly ends with no error: b drops a's link to
// it, or b stops, and half-closes its link to a.
func TestASessionEndedCleanlyEndsWithNoError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to string
		end      func(c *proctest.Cluster)
	}{
		{"dropped", "a", "b", func(c *proctest.Cluster) { c.Node("b").Disconnect("a") }},
		{"stopped", "b", "a", func(c *proctest.Cluster) { c.Stop("b") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &linkHooks{}
				c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h.hooks())}, "a", "b")
				if err := proc.Named[*testpb.Ping](tc.to, "x").Send(t.Context(), c.Node(tc.from), &testpb.Ping{}); err != nil {
					t.Fatal(err)
				}
				tc.end(c)
				synctest.Wait()
				if ended := h.ended(); len(ended) != 1 || ended[0] != nil {
					t.Fatalf("the session ended with %v", ended)
				}
			})
		})
	}
}

// A node that cuts its peer's link, having no way to answer back, declares
// the peer down, as for any link that ended.
func TestACutLinkEndsTheSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &linkHooks{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(unreachable(nil)), hooksOn("a", h.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := proc.Named[*testpb.Ping]("a", "nobody").Call[*testpb.Ping](t.Context(), b, &testpb.Ping{}); !errors.Is(err, proc.ErrNoConnection) {
			t.Fatalf("call: %v", err)
		}
		synctest.Wait()
		if slices.Contains(peersOf(a), "b") || len(h.ended()) != 1 {
			t.Fatalf("a's peers %v, sessions with b ended %v", peersOf(a), h.ended())
		}
	})
}
