package proc_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// errNegativeTwo is the sentinel echo answers a call with N == -2 with.
var errNegativeTwo = errors.New("negative two")

// echo replies Pong{N+1} to Ping messages and calls, errors on N < 0
// (errNegativeTwo on N == -2), stops on N == 0 with "normal", crashes with
// "boom" on N == -100, and panics with "kaboom" on N == -200.
func echo(p *proc.Process[*testpb.Ping]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		if m.Down != nil {
			continue
		}
		switch {
		case m.Body.N == 0:
			return nil
		case m.Body.N == -100:
			return errors.New("boom")
		case m.Body.N == -200:
			panic("kaboom")
		case m.Body.N == -300:
			runtime.Goexit()
		case m.IsCall() && m.Body.N == -2:
			_ = m.Reply(nil, errNegativeTwo)
		case m.IsCall() && m.Body.N < 0:
			_ = m.Reply(nil, errors.New("negative: "+strconv.FormatInt(m.Body.N, 10)))
		case m.IsCall():
			_ = m.Reply(&testpb.Pong{N: m.Body.N + 1}, nil)
		default:
			_ = p.SendTo(m.From, &testpb.Pong{N: m.Body.N + 1})
		}
	}
}

// spawnEcho spawns echo on n.
func spawnEcho(t *testing.T, n *proc.Node, opts ...proc.SpawnOption) proc.Addr[*testpb.Ping] {
	t.Helper()
	a, err := n.Spawn(echo, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// collector is an untyped process that forwards everything it receives to a channel.
func collector(t testing.TB, n *proc.Node) (proc.Addr[proto.Message], <-chan proc.Msg[proto.Message]) {
	t.Helper()
	ch := make(chan proc.Msg[proto.Message], 4096)
	addr, err := n.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ch <- m
		}
	}, proc.WithLabel("collector"))
	if err != nil {
		t.Fatal(err)
	}
	return addr, ch
}

// watcher is a process that monitors whatever PIDs it is sent and forwards Downs.
func watcher(t testing.TB, n *proc.Node) (*proc.Process[proto.Message], <-chan proc.Msg[proto.Message]) {
	t.Helper()
	ch := make(chan proc.Msg[proto.Message], 64)
	ready := make(chan *proc.Process[proto.Message], 1)
	_, err := n.Spawn[proto.Message](func(p *proc.Process[proto.Message]) error {
		ready <- p
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ch <- m
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return <-ready, ch
}

// answering passes on every message it gets and answers the calls.
func answering(t *testing.T, n *proc.Node) (proc.Addr[*testpb.Ping], <-chan proc.Msg[*testpb.Ping]) {
	t.Helper()
	got := make(chan proc.Msg[*testpb.Ping], 8)
	addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			got <- m
			if m.IsCall() {
				_ = m.Reply(&testpb.Pong{}, nil)
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return addr, got
}

// recv returns the next message on ch.
func recv[M proto.Message](t testing.TB, ch <-chan proc.Msg[M]) proc.Msg[M] {
	t.Helper()
	return within(t, ch, "message")
}

// within returns the next value on ch, what it is named in the failure.
func within[T any](t testing.TB, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s", what)
		panic("unreachable")
	}
}

// noMore fails if a message arrives on ch soon.
func noMore[M proto.Message](t *testing.T, ch <-chan proc.Msg[M]) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("unexpected %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// heard is one call of a recorder's hooks.
type heard struct {
	kind    string           // "spawn", "exit", "link-up", "link-down", "dead-letter", "member-up" or "member-down"
	process proc.ProcessInfo // spawn, exit
	reason  string           // exit, dead letter
	peer    proc.NodeID      // link up, link down
	err     error            // link down
	from    proc.PID         // dead letter
	to      proc.PID         // dead letter
	body    proto.Message    // dead letter
	member  proc.Member      // member up, member down
}

// recorder is a Hooks that passes what it hears to each listener, from when
// it listens on; a listener whose buffer is full misses the event.
type recorder struct {
	proc.NopHooks
	mu        sync.Mutex
	listeners []chan heard
}

// listen returns what r hears from now on.
func (r *recorder) listen() <-chan heard {
	ch := make(chan heard, 1024)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.listeners = append(r.listeners, ch)
	return ch
}

func (r *recorder) tell(ev heard) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ch := range r.listeners {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (r *recorder) OnSpawn(info proc.ProcessInfo) { r.tell(heard{kind: "spawn", process: info}) }
func (r *recorder) OnExit(info proc.ProcessInfo, reason string) {
	r.tell(heard{kind: "exit", process: info, reason: reason})
}
func (r *recorder) OnDeadLetter(from, to proc.PID, body proto.Message, reason string) {
	r.tell(heard{kind: "dead-letter", from: from, to: to, body: body, reason: reason})
}
func (r *recorder) OnLinkUp(peer proc.NodeID) { r.tell(heard{kind: "link-up", peer: peer}) }
func (r *recorder) OnLinkDown(peer proc.NodeID, err error) {
	r.tell(heard{kind: "link-down", peer: peer, err: err})
}
func (r *recorder) OnMemberUp(m proc.Member)   { r.tell(heard{kind: "member-up", member: m}) }
func (r *recorder) OnMemberDown(m proc.Member) { r.tell(heard{kind: "member-down", member: m}) }

// recordOn makes r hear node's hooks, beside any it has: on each start of
// it, Restart included.
func recordOn(node string, r *recorder) proctest.Option {
	return proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == node {
			cfg.Hooks = proc.JoinHooks(cfg.Hooks, r)
		}
	})
}

// nextEvent returns the next event on ch of one of kinds, skipping the rest.
func nextEvent(t *testing.T, ch <-chan heard, kinds ...string) heard {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if slices.Contains(kinds, ev.kind) {
				return ev
			}
		case <-deadline:
			t.Fatalf("timeout waiting for %v", kinds)
		}
	}
}

// ctx is t's context, ended after 5s at the latest.
func ctx(t testing.TB) context.Context {
	c, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return c
}

// eventually polls cond until it holds, for up to 5s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitWatchers waits until pid on n has want watchers.
func waitWatchers(t *testing.T, n *proc.Node, pid proc.PID, want int) {
	t.Helper()
	eventually(t, fmt.Sprintf("%v to have %d watchers", pid, want), func() bool {
		info, ok := n.Process(pid)
		return ok && info.Watchers == want
	})
}

// waitNoPeer waits until n has no link with peer.
func waitNoPeer(t *testing.T, n *proc.Node, peer string) {
	t.Helper()
	eventually(t, n.Name()+"'s links to "+peer+" to go", func() bool { return !slices.Contains(n.Peers(), peer) })
}

// countingHooks counts what each hook is called for.
type countingHooks struct {
	proc.NopHooks
	spawns, exits, sends, receives, deadLetters, linkUps, linkDowns, memberUps, memberDowns atomic.Int64
	lastDead                                                                                atomic.Pointer[string]
}

func (h *countingHooks) OnSpawn(proc.ProcessInfo)        { h.spawns.Add(1) }
func (h *countingHooks) OnExit(proc.ProcessInfo, string) { h.exits.Add(1) }
func (h *countingHooks) OnSend(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.sends.Add(1)
	return md, nil
}
func (h *countingHooks) OnReceive(_ proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.receives.Add(1)
	return md, nil
}
func (h *countingHooks) OnDeadLetter(_, _ proc.PID, _ proto.Message, reason string) {
	h.deadLetters.Add(1)
	h.lastDead.Store(&reason)
}
func (h *countingHooks) OnLinkUp(proc.NodeID)          { h.linkUps.Add(1) }
func (h *countingHooks) OnLinkDown(proc.NodeID, error) { h.linkDowns.Add(1) }
func (h *countingHooks) OnMemberUp(proc.Member)        { h.memberUps.Add(1) }
func (h *countingHooks) OnMemberDown(proc.Member)      { h.memberDowns.Add(1) }
