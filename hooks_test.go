package proc_test

import (
	"context"
	"errors"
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

// tracer is a Hooks that behaves like a tracer would: it stamps a span id on
// what leaves and on what is being handled, and records when each ends.
type tracer struct {
	name string

	mu     sync.Mutex
	seq    int
	events []string
}

// hooks are its methods, as Hooks.
func (tr *tracer) hooks() proc.Hooks { return proc.Hooks{OnSend: tr.OnSend, OnReceive: tr.OnReceive} }

func (tr *tracer) log(s string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.events = append(tr.events, s)
}

func (tr *tracer) next() string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.seq++
	return tr.name + string(rune('0'+tr.seq))
}

func (tr *tracer) Events() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.events)
}

func stamp(md proc.Metadata, key, val string) proc.Metadata {
	out := proc.Metadata{key: val}
	for k, v := range md {
		if k != key {
			out[k] = v
		}
	}
	return out
}

func (tr *tracer) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	id := tr.next()
	kind := "send"
	if s.Call {
		kind = "call"
	}
	tr.log(kind + " " + id + " parent=" + md["span"] + " label=" + s.FromLabel)
	return stamp(md, "span", id), func(err error) {
		msg := "end " + id
		if err != nil {
			msg += " err=" + err.Error()
		}
		tr.log(msg)
	}
}

func (tr *tracer) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	id := tr.next()
	what := "msg"
	if r.Down != nil {
		what = "down"
	}
	tr.log("recv " + id + " parent=" + md["span"] + " " + what + " label=" + r.Label)
	return stamp(md, "span", id), func(err error) {
		msg := "handled " + id
		if err != nil {
			msg += " err=" + err.Error()
		}
		tr.log(msg)
	}
}

func TestMetadataFlowsThroughProcesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &tracer{name: "s"}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(tr.hooks())}, "a", "b")
		a, b := c.Node("a"), c.Node("b")

		sink, got := collector(t, b)
		// relay forwards what it receives: its sends inherit the message's
		// metadata (tenant) and the span OnReceive stamped.
		relay, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if err := sink.Send(p.Context(), p, m.Body); err != nil {
					return err
				}
			}
		}, proc.WithLabel("relay"))
		ctx := proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"})
		if err := relay.Send(ctx, a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		m := recv(t, got)
		if m.Metadata["tenant"] != "acme" {
			t.Fatalf("tenant lost: %v", m.Metadata)
		}
		// The chain: node send s1 -> relay handles as s2 -> relay's send s3 is
		// a child of s2 -> the collector handles it as s4, child of s3.
		if m.Metadata["span"] != "s4" {
			t.Fatalf("span chain: %v\n%s", m.Metadata, strings.Join(tr.Events(), "\n"))
		}
		events := tr.Events()
		for _, want := range []string{
			"send s1 parent= label=",
			"recv s2 parent=s1 msg label=relay",
			"send s3 parent=s2 label=relay",
			"recv s4 parent=s3 msg label=collector",
			"end s1",
		} {
			if !slices.Contains(events, want) {
				t.Errorf("missing %q in\n%s", want, strings.Join(events, "\n"))
			}
		}
		// Handling ends at the next Receive: send another message and s2 closes.
		// By then the relay's send has returned too: s3 ended. (The collector
		// may have its message before that.)
		_ = relay.Send(ctx, a, &testpb.Ping{N: 2})
		recv(t, got)
		for _, want := range []string{"handled s2", "end s3"} {
			if !slices.Contains(tr.Events(), want) {
				t.Fatalf("missing %q in\n%s", want, strings.Join(tr.Events(), "\n"))
			}
		}
	})
}

func TestDoneSeesTheWrongReplyType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got error
		h := proc.Hooks{OnSend: func(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			return md, func(err error) { got = err }
		}}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", h)}, "a", "b")
		for _, target := range []string{"a", "b"} {
			got = nil
			e := spawnEcho(t, c.Node(target)) // replies Pong
			_, err := e.Call[*testpb.Ping](ctx(t), c.Node("a"), &testpb.Ping{N: 1})
			if err != proc.ErrType || got != err {
				t.Fatalf("target %s: Call %v, Done %v, want ErrType for both", target, err, got)
			}
		}
	})
}

func TestDoneReportsOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := &tracer{name: "d"}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(tr.hooks())}, "a")
		a := c.Node("a")
		e, _ := a.Spawn(echo, proc.WithLabel("echo"))
		// A call ends with its error.
		if _, err := e.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: -1}); err == nil {
			t.Fatal("expected error")
		}
		// A send that cannot route ends with that error.
		_ = proc.Named[*testpb.Ping]("nowhere", "x").Send(t.Context(), a, &testpb.Ping{})
		// A process that exits abnormally ends its handling with the reason.
		_ = e.Send(t.Context(), a, &testpb.Ping{N: -100})
		w, ch := watcher(t, a)
		w.Monitor(e)
		recv(t, ch)
		time.Sleep(20 * time.Millisecond)
		ev := strings.Join(tr.Events(), "\n")
		for _, want := range []string{"err=negative: -1", "err=proc: link to nowhere", "err=boom"} {
			if !strings.Contains(ev, want) {
				t.Errorf("missing %q in\n%s", want, ev)
			}
		}
		// A Down is received like a message.
		if !strings.Contains(ev, " down label=") {
			t.Errorf("no down receive in\n%s", ev)
		}
	})
}

// Config.Hooks run in the order listed, one with no funcs skipped: each
// OnSend and OnReceive is given the metadata the one before returned.
func TestHooksRunInTheOrderListed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second := &tracer{name: "f"}, &tracer{name: "s"}
		n := lone(t, proc.Config{Hooks: []proc.Hooks{first.hooks(), {}, second.hooks()}})
		sink, got := collector(t, n)
		ctx := proc.WithMetadata(t.Context(), proc.Metadata{"span": "root"})
		if err := sink.Send(ctx, n, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if m := recv(t, got); m.Metadata["span"] != "s2" {
			t.Fatalf("the process has %v", m.Metadata)
		}
		// The collector waits in its next Receive, which ends the handling.
		// Events are sorted: a send's end and its receipt race.
		synctest.Wait()
		for tr, want := range map[*tracer][]string{
			first:  {"end f1", "handled f2", "recv f2 parent=s1 msg label=collector", "send f1 parent=root label="},
			second: {"end s1", "handled s2", "recv s2 parent=f2 msg label=collector", "send s1 parent=f1 label="},
		} {
			if got := slices.Sorted(slices.Values(tr.Events())); !slices.Equal(got, want) {
				t.Errorf("%s heard %q, want %q", tr.name, got, want)
			}
		}
	})
}

// Each Hooks listed hears every event, with a Hooks of no funcs between
// them.
func TestEveryHooksListedHearsEachEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		one, two := &countingHooks{}, &countingHooks{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = []proc.Hooks{one.hooks(), {}, two.hooks()}
				cfg.Membership = m
			}
		})}, "a", "b")
		a := c.Node("a")
		e, _ := a.Spawn(echo)
		if _, err := e.Call[*testpb.Pong](t.Context(), c.Node("b"), &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		_ = e.Send(t.Context(), a, &testpb.Ping{N: -100}) // echo exits
		synctest.Wait()
		_ = e.Send(t.Context(), a, &testpb.Ping{}) // a dead letter
		cee := proc.Member{Name: "c", Incarnation: 1}
		m.events <- proc.MemberEvent{Member: cee, Up: true}
		m.events <- proc.MemberEvent{Member: cee}
		flush(m)
		c.Kill("b")
		synctest.Wait()

		if got1, got2 := one.counts(), two.counts(); got1 != got2 || slices.Contains(got1[:], 0) {
			t.Fatalf("heard %v and %v", got1, got2)
		}
	})
}

// exitOrderHooks notes whether a caller heard ErrNoProc before the dead letter
// for its call was counted: OnDeadLetter waits a moment for the caller.
type exitOrderHooks struct {
	answered, counted chan struct{}
	early             bool // read after counted
}

// hooks are its methods, as Hooks.
func (h *exitOrderHooks) hooks() proc.Hooks { return proc.Hooks{OnDeadLetter: h.OnDeadLetter} }

func (h *exitOrderHooks) OnDeadLetter(_, _ proc.PID, _ proto.Message, reason string) {
	if reason != proc.ReasonNoProc {
		return
	}
	select {
	case <-h.answered:
		h.early = true
	case <-time.After(100 * time.Millisecond):
	}
	close(h.counted)
}

// A call still queued when its process exits is a dead letter, counted
// before its caller hears ErrNoProc, as when a call finds no process.
func TestExitCountsQueuedCallBeforeAnswering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &exitOrderHooks{answered: make(chan struct{}), counted: make(chan struct{})}
		n, err := proc.NewNode(proc.Config{Admit: proc.AdmitAll, Name: "a", Resolver: proc.StaticResolver{}, Hooks: []proc.Hooks{h.hooks()}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(t.Context()) })
		release := make(chan struct{})
		pid, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-release
			return nil // exits with the call still queued
		})
		if err != nil {
			t.Fatal(err)
		}
		errs := make(chan error, 1)
		go func() {
			_, err := pid.Call[*testpb.Ping](t.Context(), n, &testpb.Ping{})
			close(h.answered)
			errs <- err
		}()
		eventually(t, "the call to be queued", func() bool {
			info, _ := n.Process(pid.PID())
			return info.Mailbox.Depth == 1
		})
		close(release)
		if err := <-errs; !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("got %v", err)
		}
		<-h.counted
		if h.early {
			t.Fatal("the caller heard before its dead letter was counted")
		}
	})
}

// panicOnSpawn is hooks whose OnSpawn panics.
var panicOnSpawn = proc.Hooks{OnSpawn: func(proc.Info) { panic("OnSpawn") }}

// A process whose OnSpawn hook panics runs all the same: the panic reaches
// Spawn's caller, and the process, registered and counted, stops with its
// node like any other.
// Guards I29.
func TestAProcessRunsWhenItsSpawnHookPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(panicOnSpawn)}, "a")
		a := c.Node("a")
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("Spawn did not panic")
				}
			}()
			_, _ = a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				_, err := p.Receive()
				return err
			})
		}()
		if got := len(a.Processes()); got != 1 {
			t.Fatalf("%d processes", got)
		}
		sctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := a.Stop(sctx); err != nil {
			t.Fatalf("stop: %v", err)
		}
	})
}

// Each hook hears what happened, and to what.
func TestHooksHearWhatHappened(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", r.hooks())}, "a", "b")
		a := c.Node("a")
		events := r.listen()

		e, _ := a.Spawn(echo, proc.WithLabel("echo"))
		if ev := nextEvent(t, events, "spawn"); ev.process.PID != e.PID() || ev.process.Label != "echo" {
			t.Fatalf("%+v", ev)
		}
		_ = proc.AddrOf[*testpb.Pong](e.PID()).Send(t.Context(), a, &testpb.Pong{})
		if ev := nextEvent(t, events, "dead-letter"); ev.to != e.PID() || ev.from != a.PID() || ev.reason != proc.ReasonType {
			t.Fatalf("%+v", ev)
		} else if _, ok := ev.body.(*testpb.Pong); !ok {
			t.Fatalf("body %T", ev.body)
		}
		_ = e.Send(t.Context(), a, &testpb.Ping{N: -100})
		if ev := nextEvent(t, events, "exit"); ev.process.PID != e.PID() || ev.reason != "boom" {
			t.Fatalf("%+v", ev)
		}
		e2, _ := c.Node("b").Spawn(echo)
		if _, err := e2.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if ev := nextEvent(t, events, "link-up"); ev.peer.Name != "b" {
			t.Fatalf("%+v", ev)
		}
		c.Kill("b")
		if ev := nextEvent(t, events, "link-down"); ev.peer.Name != "b" || ev.err == nil {
			t.Fatalf("%+v", ev)
		}
	})
}

// A peer that stops, closing its side cleanly, still ends the session.
func TestLinkDownWithoutError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &recorder{}
		c := proctest.NewWith(t, []proctest.Option{hooksOn("a", r.hooks())}, "a", "b")
		a := c.Node("a")
		events := r.listen()
		e, _ := c.Node("b").Spawn(echo)
		if _, err := e.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		c.Stop("b")
		nextEvent(t, events, "link-down")
	})
}

// orderHooks records spawns and exits in the order the node reports them,
// taking its time over each exit.
type orderHooks struct {
	mu  sync.Mutex
	log []string
}

// hooks are its methods, as Hooks.
func (h *orderHooks) hooks() proc.Hooks { return proc.Hooks{OnSpawn: h.OnSpawn, OnExit: h.OnExit} }

func (h *orderHooks) OnSpawn(info proc.Info) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.log = append(h.log, "spawn "+info.Label)
}

func (h *orderHooks) OnExit(info proc.Info, _ string) {
	time.Sleep(10 * time.Millisecond)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.log = append(h.log, "exit "+info.Label)
}

func TestExitReportedBeforeItsConsequences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A watcher that replaces what it monitors, as a supervisor does: the
		// exit must be reported (OnExit) before the replacement's spawn,
		// however long reporting it takes.
		h := &orderHooks{}
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a").Node("a")
		victim, _ := a.Spawn(echo, proc.WithLabel("victim"))
		done := make(chan struct{})
		_, _ = a.Spawn(func(p *proc.Process[proto.Message]) error {
			defer close(done)
			p.Monitor(victim)
			_ = p.Exit(victim, "boom")
			if _, err := p.Receive(); err != nil {
				return err
			}
			_, err := a.Spawn(echo, proc.WithLabel("replacement"))
			return err
		}, proc.WithLabel("watcher"))
		<-done
		h.mu.Lock()
		defer h.mu.Unlock()
		if i, j := slices.Index(h.log, "exit victim"), slices.Index(h.log, "spawn replacement"); i < 0 || j < 0 || i > j {
			t.Fatal(h.log)
		}
	})
}

// Every Done that Config.Hooks return runs, once the send has gone, the
// last listed first, so the first's span encloses the others'.
func TestDonesRunInReverse(t *testing.T) {
	for _, names := range [][]string{{"a"}, {"a", "b"}, {"a", "b", "c"}} {
		synctest.Test(t, func(t *testing.T) {
			var ran []string
			hs := []proc.Hooks{{}}
			for _, name := range names {
				hs = append(hs, proc.Hooks{OnSend: func(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
					return md, func(error) { ran = append(ran, name) }
				}})
			}
			n := lone(t, proc.Config{Hooks: hs})
			_ = proc.AddrOf[*testpb.Ping](proc.PID{Node: "a", Incarnation: n.ID().Incarnation, ID: 99}).Send(t.Context(), n, &testpb.Ping{})
			want := slices.Clone(names)
			slices.Reverse(want)
			if !slices.Equal(ran, want) {
				t.Errorf("%v: ran %v", names, ran)
			}
		})
	}
}

// sendHooks records whether each send was remote.
type sendHooks struct {
	mu     sync.Mutex
	remote []bool
}

// hooks are its methods, as Hooks.
func (h *sendHooks) hooks() proc.Hooks { return proc.Hooks{OnSend: h.OnSend} }

func (h *sendHooks) OnSend(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.remote = append(h.remote, s.Remote)
	return md, nil
}

func TestSendInfoSaysWhetherTheTargetIsRemote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &sendHooks{}
		n := lone(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		_ = proc.AddrOf[*testpb.Ping](proc.PID{Node: "a", Incarnation: n.ID().Incarnation, ID: 99}).Send(t.Context(), n, &testpb.Ping{})
		_ = proc.AddrOf[*testpb.Ping](proc.PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{})
		h.mu.Lock()
		defer h.mu.Unlock()
		if !slices.Equal(h.remote, []bool{false, true}) {
			t.Fatalf("remote %v", h.remote)
		}
	})
}

func TestReceiveInfoSaysHowLongAMessageWaited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		n := lone(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		gate := make(chan struct{})
		late, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-gate
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := late.Send(t.Context(), n, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		close(gate)
		synctest.Wait()
		if r := h.receivesOf(late.PID()); len(r) != 1 || r[0].Waited != time.Second {
			t.Fatalf("received %+v", r)
		}
	})
}

// The messages of a batch have its wait, from when its first was queued
// until the process took that one: the second here waited a second less.
// One the process waits for has waited for nothing.
func TestReceiveInfoGivesABatchItsFirstMessagesWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		n := lone(t, proc.Config{Hooks: []proc.Hooks{h.hooks()}})
		gate := make(chan struct{})
		late, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			<-gate
			for range 3 {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		send := func() {
			if err := late.Send(t.Context(), n, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
		}
		send()
		time.Sleep(time.Second)
		send()
		time.Sleep(time.Second)
		close(gate)
		synctest.Wait() // it took both, and waits
		time.Sleep(time.Second)
		send()
		synctest.Wait()
		r := h.receivesOf(late.PID())
		if len(r) != 3 || r[0].Waited != 2*time.Second || r[1].Waited != 2*time.Second || r[2].Waited != 0 {
			t.Fatalf("received %+v", r)
		}
	})
}

// OnReceive sees whether what the process takes is a call, and how long it
// waited in the mailbox: a Down, which nobody queued, waited for nothing.
func TestOnReceiveSeesTheCallAndTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a").Node("a")
		target := spawnEcho(t, a)
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			p.Monitor(target)
			time.Sleep(time.Second)
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.IsCall() {
					_ = m.Reply(&testpb.Pong{}, nil)
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		synctest.Wait() // it took the message, and waits
		if _, err := addr.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if err := target.Send(t.Context(), a, &testpb.Ping{N: 0}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		got := h.receivesOf(addr.PID())
		if len(got) != 3 {
			t.Fatalf("%d receives", len(got))
		}
		for i, want := range []struct {
			call, down bool
			waited     time.Duration
		}{{false, false, time.Second}, {true, false, 0}, {false, true, 0}} {
			if r := got[i]; r.Call != want.call || (r.Down != nil) != want.down || r.Waited != want.waited {
				t.Errorf("receive %d: call %v, down %v, waited %v", i, r.Call, r.Down != nil, r.Waited)
			}
		}
	})
}

// OnReceive's Done runs once for each message: when the process next calls
// Receive, here one that times out, or exits.
func TestOnReceiveDoneRunsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newTapHooks()
		a := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(h.hooks())}, "a").Node("a")
		addr, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			_, _ = p.ReceiveTimeout(time.Second)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		reason := exitOf(t, a, addr)
		if err := addr.Send(t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		<-reason
		h.mu.Lock()
		defer h.mu.Unlock()
		if n := h.dones[addr.PID()]; n != 1 {
			t.Fatalf("Done ran %d times", n)
		}
	})
}

// snapshotHooks checks, as each hook of a node runs, that the node's
// snapshots show the change the hook reports.
type snapshotHooks struct {
	node atomic.Pointer[proc.Node]

	mu    sync.Mutex
	heard []string
	wrong []string
}

// hooks are its methods, as Hooks.
func (h *snapshotHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn: h.OnSpawn, OnExit: h.OnExit, OnLinkUp: h.OnLinkUp,
		OnLinkDown: h.OnLinkDown, OnMemberUp: h.OnMemberUp, OnMemberDown: h.OnMemberDown,
	}
}

func (h *snapshotHooks) check(event string, shown func(*proc.Node) bool) {
	n := h.node.Load()
	if n == nil {
		return
	}
	ok := shown(n)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heard = append(h.heard, event)
	if !ok {
		h.wrong = append(h.wrong, event)
	}
}

// running says whether Process finds pid, and whether Processes lists it.
func running(n *proc.Node, pid proc.PID) (found, listed bool) {
	_, found = n.Process(pid)
	return found, slices.ContainsFunc(n.Processes(), func(i proc.Info) bool { return i.PID == pid })
}

// linked says whether n's Info lists a link with peer.
func linked(n *proc.Node, peer proc.NodeID) bool {
	return slices.ContainsFunc(n.Info().Links, func(l proc.LinkInfo) bool { return l.Peer == peer })
}

// member says whether n's Members lists m.
func member(n *proc.Node, m proc.Member) bool {
	return slices.ContainsFunc(n.Members(), func(x proc.Member) bool { return x.Name == m.Name && x.Incarnation == m.Incarnation })
}

func (h *snapshotHooks) OnSpawn(info proc.Info) {
	h.check("spawn", func(n *proc.Node) bool {
		found, listed := running(n, info.PID)
		return found && listed
	})
}

func (h *snapshotHooks) OnExit(info proc.Info, _ string) {
	h.check("exit", func(n *proc.Node) bool {
		found, listed := running(n, info.PID)
		return !found && !listed
	})
}

func (h *snapshotHooks) OnLinkUp(peer proc.NodeID) {
	h.check("link-up", func(n *proc.Node) bool { return linked(n, peer) })
}

func (h *snapshotHooks) OnLinkDown(peer proc.NodeID, _ error) {
	h.check("link-down", func(n *proc.Node) bool { return !linked(n, peer) })
}

func (h *snapshotHooks) OnMemberUp(m proc.Member) {
	h.check("member-up", func(n *proc.Node) bool { return member(n, m) })
}

func (h *snapshotHooks) OnMemberDown(m proc.Member) {
	h.check("member-down", func(n *proc.Node) bool { return !member(n, m) })
}

// A snapshot taken as a hook runs shows the change the hook reports: a
// process spawned or gone, a session begun or ended, a member listed or
// not.
// Guards I39.
func TestHooksRunOnceSnapshotsShowTheChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &snapshotHooks{}
		m := &fakeMembership{events: make(chan proc.MemberEvent)}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
			if name == "a" {
				cfg.Hooks = append(cfg.Hooks, h.hooks())
				cfg.Membership = m
			}
		})}, "a", "b")
		a := c.Node("a")
		h.node.Store(a)

		e, _ := a.Spawn(echo)
		_ = e.Send(t.Context(), a, &testpb.Ping{N: -100}) // echo exits
		b, _ := c.Node("b").Spawn(echo)
		if _, err := b.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		cee := proc.Member{Name: "c", Incarnation: 1, Metadata: map[string]string{"zone": "x"}}
		m.events <- proc.MemberEvent{Member: cee, Up: true}
		m.events <- proc.MemberEvent{Member: cee}
		flush(m)
		c.Kill("b")
		synctest.Wait()

		h.mu.Lock()
		defer h.mu.Unlock()
		for _, want := range []string{"spawn", "exit", "link-up", "member-up", "member-down", "link-down"} {
			if !slices.Contains(h.heard, want) {
				t.Errorf("no %s heard: %v", want, h.heard)
			}
		}
		if len(h.wrong) > 0 {
			t.Fatalf("snapshots did not show %v", h.wrong)
		}
	})
}
