package proc

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// helloStream reports the Hello it sends.
type helloStream struct {
	*fakeStream
	hello chan struct{}
}

func (h helloStream) Send(*procv1.Hello) error {
	close(h.hello)
	return nil
}

// A dial that reached b#2 drops a's links with b#1 before its link goes in.
// If a hears b#3 is up meanwhile, the dial is refused.
// Guards I05, I09.
func TestDialRefusedWhenANewerIncarnationCameMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		e.links(t, 1)
		admitted := make(chan error, 1)
		go func() {
			e.n.mu.Lock()
			defer e.n.mu.Unlock()
			e.n.record("b").newest = 1
			admitted <- e.n.admitOut(NodeID{Name: "b", Incarnation: 2}, 0)
		}()
		<-e.h.entered
		e.n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 3}, Up: true})
		close(e.h.release)
		if err := <-admitted; err == nil || err.Error() != "proc: b#2 is an old incarnation: a has seen b#3" {
			t.Fatalf("got %v", err)
		}
	})
}

// A link from b#3 waits to go in behind a change to b's links, its Hello
// sent, while a hears b#4 is up: then it is refused.
// Guards I04, I09.
func TestLinkRefusedWhenANewerIncarnationCameMeanwhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newSettleEnv(t)
		e.links(t, 2)
		disconnected := make(chan struct{})
		go func() { e.n.Disconnect("b"); close(disconnected) }()
		<-e.h.entered
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(mdNode, "b", mdIncarnation, "3", mdVersion, strconv.Itoa(protoVersion)))
		fs := helloStream{&fakeStream{ctx: ctx, recvErr: io.EOF, recv: make(chan *procv1.Frame)}, make(chan struct{})}
		served := make(chan error, 1)
		go func() { served <- e.n.serveLink(fs) }()
		<-fs.hello
		e.n.memberEvent(MemberEvent{Member: Member{Name: "b", Incarnation: 4}, Up: true})
		close(e.h.release)
		<-disconnected
		select {
		case err := <-served:
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "b#3 is an old incarnation: a has seen b#4") {
				t.Fatalf("got %v", err)
			}
		case <-time.After(time.Second):
			fs.end()
			t.Fatalf("b#3's link went in: %v", e.n.Info().Links)
		}
	})
}

// Nothing goes on a link for a process of another incarnation of its peer
// than the one it reaches, whose process with that ID, or call with that
// ref, would take it. One of an earlier incarnation is no process: a message
// is a dead letter here, as is a call, which fails with ErrNoProc, a watch is
// Down with noproc, and an exit, a reply or a Down is dropped. One of a later may run:
// what goes to it fails as unsent, as its node cannot be reached.
// Guards I22.
func TestALinkCarriesNothingForAnotherIncarnation(t *testing.T) {
	type ping = procv1.Hello
	for _, tc := range []struct {
		name        string
		incarnation uint64
		gone        bool
		reason      string
	}{
		{"earlier", 4, true, ReasonNoProc},
		{"later", 6, false, ReasonNoConnection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &hookLog{}
				n := newTestNode(t, "a", h.hooks())
				l := queuedLink(t, n, NodeID{Name: "b", Incarnation: 5})
				pid := PID{Node: "b", Incarnation: tc.incarnation, ID: 9}
				unsent := func(what string, err error) {
					t.Helper()
					le, ok := errors.AsType[*LinkError](err)
					if tc.gone && err != nil || !tc.gone && (!ok || !le.Unsent || !errors.Is(err, ErrNoConnection)) {
						t.Errorf("%s: %v", what, err)
					}
				}

				unsent("a message", AddrOf[*ping](pid).Send(t.Context(), n, &ping{}))
				_, err := AddrOf[*ping](pid).Call[*ping](t.Context(), n, &ping{})
				if tc.gone != errors.Is(err, ErrNoProc) {
					t.Errorf("a call: %v", err)
				} else if !tc.gone {
					unsent("a call", err)
				}
				if n.pendingMu.Lock(); len(n.pending) != 0 {
					t.Error("the call is pending still")
				}
				n.pendingMu.Unlock()
				var want []string
				if tc.gone { // the message and the call
					want = slices.Repeat([]string{fmt.Sprintf("dead-letter <a.1.0> %v braid.proc.v1.Hello noproc", pid)}, 2)
				}
				if got := h.log(); !slices.Equal(got, want) {
					t.Errorf("dead letters %q, want %q", got, want)
				}
				unsent("an exit", n.Exit(t.Context(), pid, "bye"))

				got := make(chan string, 2)
				if _, err := n.Spawn(func(p *Process[*ping]) error {
					p.SetTrapExit(true)
					p.Link(pid)
					p.Monitor(pid)
					for range 2 {
						switch m, err := p.Receive(); {
						case err != nil:
							return err
						case m.Exited != nil:
							got <- fmt.Sprint("exited ", m.Exited.PID, " ", m.Exited.Reason)
						default:
							got <- fmt.Sprint("down ", m.Down.PID, " ", m.Down.Reason)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				for _, what := range []string{"exited", "down"} {
					select {
					case g := <-got:
						if want := fmt.Sprint(what, " ", pid, " ", tc.reason); g != want {
							t.Errorf("a watch: %s, want %s", g, want)
						}
					default:
						t.Errorf("no %s", what)
					}
				}

				// What answers a request that came by via, which is cut if the
				// answer may still be waited for.
				via := &inLink{peer: NodeID{Name: "b", Incarnation: tc.incarnation}, done: make(chan struct{})}
				unsent("a reply", n.reply(pid, 7, answerTo{via: via}, &ping{}, procv1.Status_STATUS_OK, "", false))
				unsent("a Down", n.down(n.PID(), watcher{pid: pid, via: via}, 8, ReasonNormal, true))
				select {
				case <-via.done:
					if tc.gone {
						t.Error("an answer no one waits for cut the link its request came by")
					}
				default:
					if !tc.gone {
						t.Error("the link of a request that gets no answer is up")
					}
				}
				if q := waiting(l.q); q != 0 {
					t.Fatalf("%d envelopes went on the link", q)
				}

				if err := Named[*ping]("b", "x").Send(t.Context(), n, &ping{}); err != nil || waiting(l.q) != 1 {
					t.Fatalf("a message by name: %v, %d queued", err, waiting(l.q))
				}
			})
		})
	}
}

// What dispatch answers while a dial is under way goes out on its link only
// if that reaches the incarnation that asked.
// Guards I22.
func TestAnAnswerQueuedOnADialGoesToItsIncarnationAlone(t *testing.T) {
	n := newTestNode(t, "a")
	l := testOutLink(t, n, NodeID{Name: "b", Incarnation: 5})
	var answers []*outEnv
	for _, incarnation := range []uint64{4, 5} {
		env, err := n.replyEnv(incarnation, 7, nil, procv1.Status_STATUS_OK, "")
		if err != nil {
			t.Fatal(err)
		}
		answers = append(answers, env)
	}
	n.mu.Lock()
	_, err := n.putOut(l, answers)
	n.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if got := l.q.drain(); len(got) != 1 || got[0] != answers[1] {
		t.Fatalf("queued %v", got)
	}
	n.mu.Lock()
	n.setOut(n.record("b"), "b", nil)
	n.record("b").announcing = 0
	n.mu.Unlock()
	l.close(nil)
}

// A process a peer's envelope names is of the incarnation the link joins,
// and the Down for a name no process holds names the node alone. That of a
// watch placed on a PID names that PID, the node's own included.
func TestDispatchNamesProcessesByTheLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &hookLog{}
		n := newTestNode(t, "a", h.hooks())
		b := NodeID{Name: "b", Incarnation: 5}
		send := func(to uint64, name string) {
			n.dispatch(nil, b, nil, &procv1.Envelope{Kind: procv1.Kind_KIND_SEND, FromId: 7, ToId: to, ToName: name}, bodyTypeOf("braid.proc.v1.Hello"), nil)
		}
		send(99, "")
		send(0, "x")
		want := []string{
			"dead-letter <b.5.7> <a.1.99> braid.proc.v1.Hello noproc",
			"dead-letter <b.5.7> " + PID{Node: "a"}.String() + " braid.proc.v1.Hello noproc",
		}
		if got := h.log(); !slices.Equal(got, want) {
			t.Errorf("dead letters %q, want %q", got, want)
		}

		l := queuedLink(t, n, b)
		downs := make(chan PID, 3)
		p, err := n.Spawn(func(p *Process[*procv1.Hello]) error {
			p.Monitor(Name{Node: "b", Name: "x"})
			p.Monitor(PID{Node: "b", Incarnation: 5, ID: 9})
			p.Monitor(PID{Node: "b", Incarnation: 5})
			for range 3 {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				downs <- m.Down.PID
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for i, env := range l.q.drain() {
			n.dispatch(nil, b, nil, &procv1.Envelope{Kind: procv1.Kind_KIND_DOWN, FromId: []uint64{0, 9, 0}[i], ToId: p.PID().ID, Ref: env.GetRef()}, bodyType{}, nil)
		}
		for _, want := range []PID{{Node: "b"}, {Node: "b", Incarnation: 5, ID: 9}, {Node: "b", Incarnation: 5}} {
			if got := <-downs; got != want {
				t.Errorf("a Down of %v, want %v", got, want)
			}
		}
	})
}

// An envelope says only what the peer cannot know: a message its kind not at
// all, an answered call no status, the Down of a watch placed on a PID not
// whose it is, and a demonitor not whose it was.
func TestAnEnvelopeSaysOnlyWhatThePeerCannotKnow(t *testing.T) {
	type ping = procv1.Hello
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		b := NodeID{Name: "b", Incarnation: 5}
		l := queuedLink(t, n, b)
		ask := func(env *procv1.Envelope) {
			env.FromId = 7
			n.dispatch(nil, b, nil, env, bodyTypeOf("braid.proc.v1.Hello"), nil)
		}
		p, err := n.Spawn(func(p *Process[*ping]) error {
			b := PID{Node: "b", Incarnation: 5, ID: 9}
			p.Demonitor(p.Monitor(b))
			_ = p.SendTo(b, &ping{})
			m, err := p.Receive()
			if err != nil {
				return err
			}
			return m.Reply(&ping{}, nil)
		}, WithName("x"))
		if err != nil {
			t.Fatal(err)
		}
		id := p.PID().ID
		ask(&procv1.Envelope{Kind: procv1.Kind_KIND_MONITOR, ToId: id, Ref: 1})
		ask(&procv1.Envelope{Kind: procv1.Kind_KIND_MONITOR, ToName: "x", Ref: 2})
		ask(&procv1.Envelope{Kind: procv1.Kind_KIND_MONITOR, ToId: 99, Ref: 3})
		ask(&procv1.Envelope{Kind: procv1.Kind_KIND_MONITOR, ToName: "y", Ref: 4})
		ask(&procv1.Envelope{Kind: procv1.Kind_KIND_CALL, ToName: "x", Ref: 5})
		synctest.Wait()

		want := map[string]int{
			fmt.Sprintf(`kind:KIND_MONITOR from_id:%d to_id:9 ref:R`, id):              1,
			`kind:KIND_DEMONITOR to_id:9 ref:R`:                                        1,
			fmt.Sprintf(`from_id:%d to_id:9`, id):                                      1,
			`kind:KIND_DOWN to_id:7 ref:3 reason:"noproc"`:                             1,
			`kind:KIND_DOWN to_id:7 ref:4 reason:"noproc"`:                             1,
			`kind:KIND_REPLY ref:5`:                                                    1,
			`kind:KIND_DOWN to_id:7 ref:1 reason:"normal"`:                             1,
			fmt.Sprintf(`kind:KIND_DOWN from_id:%d to_id:7 ref:2 reason:"normal"`, id): 1,
		}
		got := map[string]int{}
		for _, env := range l.q.drain() {
			s := strings.Join(strings.Fields(env.String()), " ")
			if k := env.GetKind(); k == procv1.Kind_KIND_MONITOR || k == procv1.Kind_KIND_DEMONITOR {
				s = strings.Replace(s, fmt.Sprint("ref:", env.GetRef()), "ref:R", 1)
			}
			got[s]++
		}
		if !maps.Equal(got, want) {
			t.Errorf("sent %v\nwant %v", got, want)
		}
	})
}
