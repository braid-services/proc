package proc_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
)

// twins is an in-memory network on which two nodes may share a name: an
// instance that was replaced and still runs, and the one that replaced it.
// A name resolves to whichever instance route last pointed it at.
type twins struct {
	t      *testing.T
	mu     sync.Mutex
	lns    map[string]*bufconn.Listener // by address
	routes map[string]string            // name -> address
}

func newTwins(t *testing.T) *twins {
	return &twins{t: t, lns: map[string]*bufconn.Listener{}, routes: map[string]string{}}
}

// start runs incarnation inc of node name, and routes the name to it.
func (w *twins) start(name string, inc uint64, configure ...func(*proc.Config)) *proc.Node {
	w.t.Helper()
	addr := fmt.Sprintf("%s-%d", name, inc) // not name#inc: # starts a URL's fragment
	ln := bufconn.Listen(1 << 20)
	cfg := proc.Config{
		Admit: proc.AdmitAll,
		Name:  name, Incarnation: inc,
		Resolver: proc.ResolverFunc(func(_ context.Context, peer string) (string, error) {
			w.mu.Lock()
			defer w.mu.Unlock()
			return "passthrough:///" + w.routes[peer], nil
		}),
		DialOptions: func(string) []grpc.DialOption {
			return []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
					w.mu.Lock()
					ln := w.lns[addr]
					w.mu.Unlock()
					if ln == nil {
						return nil, errors.New("no such address: " + addr)
					}
					return ln.DialContext(ctx)
				}),
			}
		},
		DialTimeout: 2 * time.Second,
		DialBackoff: -1,
	}
	for _, fn := range configure {
		fn(&cfg)
	}
	n, err := proc.NewNode(cfg)
	if err != nil {
		w.t.Fatal(err)
	}
	srv := grpc.NewServer()
	n.Register(srv)
	go func() { _ = srv.Serve(ln) }()
	if err := n.Start(context.Background()); err != nil {
		w.t.Fatal(err)
	}
	w.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = n.Stop(ctx)
		srv.Stop()
	})
	w.mu.Lock()
	w.lns[addr] = ln
	w.mu.Unlock()
	w.route(n)
	return n
}

// route points n's name at n.
func (w *twins) route(n *proc.Node) {
	w.mu.Lock()
	w.routes[n.ID().Name] = fmt.Sprintf("%s-%d", n.ID().Name, n.ID().Incarnation)
	w.mu.Unlock()
}

// linksOf lists n's links as peer#incarnation, outbound ones marked with >.
func linksOf(n *proc.Node) []string {
	var out []string
	for _, l := range n.Info().Links {
		s := l.Peer.String()
		if l.Outbound {
			s = ">" + s
		}
		out = append(out, s)
	}
	return out
}

func sameLinks(t *testing.T, n *proc.Node, want ...string) {
	t.Helper()
	got := linksOf(n)
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("%s's links: %v, want %v", n.ID().Name, got, want)
	}
}

func isStale(err error, old, seen string) bool {
	return errors.Is(err, proc.ErrNoConnection) && strings.Contains(err.Error(), old+" is an old incarnation: a has seen "+seen)
}

// b was replaced by incarnation 2 while incarnation 1 still runs. The old
// one's links are refused: it cannot cut a off from the current b, and its
// messages do not arrive.
// Guards I09.
func TestOldIncarnationIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		r := &recorder{}
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.Hooks = []proc.Hooks{r.hooks()} })
		old := w.start("b", 1)
		b := w.start("b", 2)
		svc := spawnEcho(t, b)
		watch, downs := watcher(t, a)
		watch.Monitor(svc)
		sink, got := collector(t, a)
		// a and the current b are linked both ways.
		if err := sink.Send(t.Context(), b, &testpb.Ping{N: 2}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		if _, err := svc.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		sameLinks(t, a, ">b#2", "b#2")

		events := r.listen()
		err := sink.Send(t.Context(), old, &testpb.Ping{N: 1})
		if !isStale(err, "b#1", "b#2") {
			t.Fatalf("the old b's send: %v", err)
		}
		var le *proc.LinkError
		if !errors.As(err, &le) || !le.Unsent {
			t.Fatalf("not reported unsent: %v", err)
		}
		if _, err := svc.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatalf("a calls the current b: %v", err)
		}
		noMore(t, got)
		noMore(t, downs)
		for len(events) > 0 {
			if e := <-events; e.kind == "link-up" || e.kind == "link-down" {
				t.Fatalf("a's links changed: %+v", e)
			}
		}
		sameLinks(t, a, ">b#2", "b#2")
	})
}

// A dial that reaches an old incarnation, through an address that still
// points at it, fails, and the links with the current one stay.
// Guards I09.
func TestDialReachingAnOldIncarnationFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		a := w.start("a", 1)
		old := w.start("b", 1)
		b := w.start("b", 2)
		sink, got := collector(t, a)
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		w.route(old)
		err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{})
		if !isStale(err, "b#1", "b#2") {
			t.Fatalf("got %v", err)
		}
		sameLinks(t, a, "b#2")
		// The refused dial made no link: the first one a makes is not a
		// reconnect.
		w.route(b)
		if err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		for _, l := range a.Info().Links {
			if l.Outbound && l.Reconnects != 0 {
				t.Fatalf("%+v", l)
			}
		}
	})
}

// The fence holds after Membership reports the newest incarnation gone: an
// older one stays refused, since the report may be wrong.
// Guards I09.
func TestFenceHoldsWhenTheNewestIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		a := w.start("a", 1, func(cfg *proc.Config) { cfg.Membership = m })
		old := w.start("b", 1)
		b := w.start("b", 2)
		sink, got := collector(t, a)
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		if err := b.Stop(ctx(t)); err != nil {
			t.Fatal(err)
		}
		waitNoPeer(t, a, "b")
		// The old b leaving lifts nothing.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: 1}}
		flush(m)
		if err := sink.Send(t.Context(), old, &testpb.Ping{}); !isStale(err, "b#1", "b#2") {
			t.Fatalf("got %v", err)
		}
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: 2}}
		flush(m)
		if err := sink.Send(t.Context(), old, &testpb.Ping{}); !isStale(err, "b#1", "b#2") {
			t.Fatalf("after b#2 left: %v", err)
		}
		// Reported up again, b#1 is not listed: nothing could reach it.
		m.events <- proc.MemberEvent{Member: proc.Member{Name: "b", Incarnation: 1}, Up: true}
		flush(m)
		if ms := a.Members(); slices.ContainsFunc(ms, func(m proc.Member) bool { return m.Name == "b" }) {
			t.Fatalf("listed %v", ms)
		}
	})
}

// Disconnect drops the links with the newest incarnation and keeps the
// fence: an older one stays refused, as nothing lifts it.
// Guards I09.
func TestDisconnectKeepsTheFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := newTwins(t)
		a := w.start("a", 1)
		old := w.start("b", 1)
		b := w.start("b", 2)
		sink, got := collector(t, a)
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		recv(t, got)
		if !a.Disconnect("b") {
			t.Fatal("no link with b#2 to drop")
		}
		if err := sink.Send(t.Context(), old, &testpb.Ping{}); !isStale(err, "b#1", "b#2") {
			t.Fatalf("got %v", err)
		}
	})
}

// oldB is node a linked with b's incarnation 1, which runs svc, and which a
// is about to see replaced by incarnation 2.
type oldB struct {
	w      *twins
	a, old *proc.Node
	svc    proc.Addr[*testpb.Ping]
	sink   proc.Addr[proto.Message]
	got    <-chan proc.Msg[proto.Message]
}

// linksIn has n send to a, which it reaches over a link of its own.
func (e oldB) linksIn(t *testing.T, n *proc.Node) {
	t.Helper()
	if err := proc.AddrOf[*testpb.Ping](e.sink).Send(t.Context(), n, &testpb.Ping{}); err != nil {
		t.Fatal(err)
	}
	recv(t, e.got)
}

// A newer incarnation takes the place of the older one: a's links with the
// old one go before the new one's come in, monitors across them fire, and
// the old one cannot link again.
// Guards I09.
func TestNewIncarnationDropsTheOldOnesLinks(t *testing.T) {
	for _, tc := range []struct {
		name   string
		linked func(e oldB, t *testing.T)               // links a with the old b
		meet   func(e oldB, t *testing.T, b *proc.Node) // links a with the new one
		want   string                                   // a's links then
	}{{
		name:   "both ways, then the new one links in",
		linked: func(e oldB, t *testing.T) { e.linksIn(t, e.old); e.linksOut(t) },
		meet:   oldB.linksIn,
		want:   "b#2",
	}, {
		name:   "out only, then the new one links in",
		linked: oldB.linksOut,
		meet:   oldB.linksIn,
		want:   "b#2",
	}, {
		name:   "in only, then a dials the new one",
		linked: func(e oldB, t *testing.T) { e.linksIn(t, e.old) },
		meet: func(e oldB, t *testing.T, _ *proc.Node) {
			if err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), e.a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
		},
		want: ">b#2",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newTwins(t)
				r := &recorder{}
				e := oldB{w: w, a: w.start("a", 1, func(cfg *proc.Config) { cfg.Hooks = []proc.Hooks{r.hooks()} }), old: w.start("b", 1)}
				e.svc = spawnEcho(t, e.old)
				e.sink, e.got = collector(t, e.a)
				watch, downs := watcher(t, e.a)
				tc.linked(e, t)
				outbound := slices.Contains(linksOf(e.a), ">b#1")
				if outbound {
					watch.Monitor(e.svc)
					waitWatchers(t, e.old, e.svc.PID(), 1)
				}
				events := r.listen()
				tc.meet(e, t, w.start("b", 2))
				if ev := nextEvent(t, events, "link-up", "link-down"); ev.kind != "link-down" || ev.peer.Incarnation != 1 || ev.err == nil || ev.err.Error() != "restarted as incarnation 2" {
					t.Fatalf("got %+v", ev)
				}
				if ev := nextEvent(t, events, "link-up", "link-down"); ev.kind != "link-up" || ev.peer.Incarnation != 2 {
					t.Fatalf("got %+v", ev)
				}
				if outbound {
					if d := recv(t, downs).Down; d == nil || d.Reason != proc.ReasonNoConnection {
						t.Fatalf("got %+v", d)
					}
				}
				sameLinks(t, e.a, tc.want)
				waitNoPeer(t, e.old, "a")
				if err := proc.AddrOf[*testpb.Ping](e.sink).Send(t.Context(), e.old, &testpb.Ping{}); !isStale(err, "b#1", "b#2") {
					t.Fatalf("the old b's send: %v", err)
				}
			})
		})
	}
}

// A node keeps a PID of a process of its own earlier start, as from a store,
// and the process of this start with its number is another: nothing
// addressed to the PID reaches it.
//
// Guards I22.
func TestAPIDOfThisNodesEarlierStartReachesNoProcess(t *testing.T) {
	h := &recorder{}
	events := h.listen()
	n := lone(t, proc.Config{Incarnation: 2, Hooks: []proc.Hooks{h.hooks()}})
	now, got := collector(t, n)
	old := now.PID()
	old.Incarnation = 1
	to := proc.AddrOf[proto.Message](old)

	if err := to.Send(t.Context(), n, &testpb.Ping{N: 1}); err != nil {
		t.Fatal(err)
	}
	if ev := nextEvent(t, events, "dead-letter"); ev.to != old || ev.reason != proc.ReasonNoProc {
		t.Errorf("a message: %+v", ev)
	}
	if _, err := to.Call[*testpb.Pong](t.Context(), n, &testpb.Ping{N: 2}); !errors.Is(err, proc.ErrNoProc) {
		t.Errorf("a call: %v", err)
	}
	if _, err := n.Wait(t.Context(), old); !errors.Is(err, proc.ErrNoProc) {
		t.Errorf("Wait: %v", err)
	}
	w, downs := watcher(t, n)
	ref := w.Monitor(old)
	if d := recv(t, downs).Down; d == nil || d.Ref != ref || d.PID != old || d.Reason != proc.ReasonNoProc {
		t.Errorf("a monitor: %+v", d)
	}
	if err := n.Exit(t.Context(), old, "bye"); err != nil {
		t.Errorf("an exit: %v", err)
	}

	// The process of this start got none of it, and runs.
	if err := now.Send(t.Context(), n, &testpb.Ping{N: 3}); err != nil {
		t.Fatal(err)
	}
	if m := recv(t, got); m.Body.(*testpb.Ping).GetN() != 3 {
		t.Fatalf("the process of this start got %v", m.Body)
	}
}

// linksOut has a reach the old b over a link of its own. Nothing answers:
// the old b needs no link back.
func (e oldB) linksOut(t *testing.T) {
	t.Helper()
	if err := proc.Named[*testpb.Ping]("b", "x").Send(t.Context(), e.a, &testpb.Ping{}); err != nil {
		t.Fatal(err)
	}
}
