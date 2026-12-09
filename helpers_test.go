package proc_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
	procv1 "braid.services/proc/proto/braid/proc/v1"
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

// held hands over the calls it takes, unanswered.
func held(t *testing.T, n *proc.Node) (proc.Addr[*testpb.Ping], <-chan proc.Msg[*testpb.Ping]) {
	t.Helper()
	ch := make(chan proc.Msg[*testpb.Ping], 8)
	addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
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
	return addr, ch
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
	kind    string        // "spawn", "exit", "link-up", "link-down", "dead-letter", "member-up" or "member-down"
	process proc.Info     // spawn, exit
	reason  string        // exit, dead letter
	peer    proc.NodeID   // link up, link down
	err     error         // link down
	from    proc.PID      // dead letter
	to      proc.PID      // dead letter
	body    proto.Message // dead letter
	member  proc.Member   // member up, member down
}

// recorder is a Hooks that passes what it hears to each listener, from when
// it listens on; a listener whose buffer is full misses the event.
type recorder struct {
	mu        sync.Mutex
	listeners []chan heard
}

// hooks are its methods, as Hooks.
func (r *recorder) hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn: r.OnSpawn, OnExit: r.OnExit, OnDeadLetter: r.OnDeadLetter,
		OnLinkUp: r.OnLinkUp, OnLinkDown: r.OnLinkDown, OnMemberUp: r.OnMemberUp,
		OnMemberDown: r.OnMemberDown,
	}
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

func (r *recorder) OnSpawn(info proc.Info) { r.tell(heard{kind: "spawn", process: info}) }
func (r *recorder) OnExit(info proc.Info, reason string) {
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

// hooksOn installs h on node, after any hooks it has: on each start of it,
// Restart included.
func hooksOn(node string, h proc.Hooks) proctest.Option {
	return proctest.WithConfig(func(name string, cfg *proc.Config) {
		if name == node {
			cfg.Hooks = append(cfg.Hooks, h)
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
	eventually(t, n.ID().Name+"'s links to "+peer+" to go", func() bool { return !slices.Contains(peersOf(n), peer) })
}

// peersOf lists the nodes n has a live link with, either way, by name:
// Info lists a peer's links side by side, so Compact leaves each once.
func peersOf(n *proc.Node) []string {
	var names []string
	for _, l := range n.Info().Links {
		if l.State == proc.LinkUp {
			names = append(names, l.Peer.Name)
		}
	}
	return slices.Compact(names)
}

// countingHooks counts what each hook is called for.
type countingHooks struct {
	spawns, exits, sends, receives, deadLetters, linkUps, linkDowns, memberUps, memberDowns atomic.Int64
	lastDead                                                                                atomic.Pointer[string]
}

// hooks are its methods, as Hooks.
func (h *countingHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn: h.OnSpawn, OnExit: h.OnExit, OnSend: h.OnSend, OnReceive: h.OnReceive,
		OnDeadLetter: h.OnDeadLetter, OnLinkUp: h.OnLinkUp, OnLinkDown: h.OnLinkDown,
		OnMemberUp: h.OnMemberUp, OnMemberDown: h.OnMemberDown,
	}
}

// counts are h's counts, in the order of Hooks' fields.
func (h *countingHooks) counts() [9]int64 {
	return [9]int64{
		h.spawns.Load(), h.exits.Load(), h.sends.Load(), h.receives.Load(), h.deadLetters.Load(),
		h.linkUps.Load(), h.linkDowns.Load(), h.memberUps.Load(), h.memberDowns.Load(),
	}
}

func (h *countingHooks) OnSpawn(proc.Info)        { h.spawns.Add(1) }
func (h *countingHooks) OnExit(proc.Info, string) { h.exits.Add(1) }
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

// lone is a node of cfg, with AdmitAll and a resolver that knows no one
// unless cfg has its own, stopped when the test ends.
func lone(t testing.TB, cfg proc.Config) *proc.Node {
	t.Helper()
	n := unstopped(t, cfg)
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// unstopped is lone, left running: node a, unless cfg names another.
func unstopped(t testing.TB, cfg proc.Config) *proc.Node {
	t.Helper()
	cfg.Admit = proc.AdmitAll
	cfg.Name = cmp.Or(cfg.Name, "a")
	if cfg.Resolver == nil {
		cfg.Resolver = proc.StaticResolver{}
	}
	n, err := proc.NewNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// inMemory serves what register registers on an in-memory listener, with
// opts, and returns the dial options that reach it.
func inMemory(t *testing.T, register func(grpc.ServiceRegistrar), opts ...grpc.ServerOption) []grpc.DialOption {
	t.Helper()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(opts...)
	register(srv)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }),
	}
}

// wired is node a behind a server with opts, and a connection to that
// server, on which a test opens links as b would.
func wired(t *testing.T, cfg proc.Config, opts ...grpc.ServerOption) (*proc.Node, *grpc.ClientConn) {
	t.Helper()
	n := unstopped(t, cfg)
	dial := inMemory(t, n.Register, opts...)
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	cc, err := grpc.NewClient("passthrough:///a", dial...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return n, cc
}

// peerLink is a link to a opened by hand, as b would open it.
type peerLink struct {
	stream grpc.BidiStreamingClient[procv1.Frame, procv1.Frame]
	end    context.CancelFunc // ends it from b's side
}

// linkAs opens a link over cc as b's incarnation inc, which counts session
// ended sessions, and returns it with a's Hello.
func linkAs(t *testing.T, cc *grpc.ClientConn, inc, session uint64) (peerLink, *procv1.Hello) {
	t.Helper()
	l, hello, err := openLink(t, cc, inc, session)
	if err != nil {
		t.Fatalf("no Hello: %v", err)
	}
	return l, hello
}

// openLink is linkAs, which returns why a refused the link.
func openLink(t *testing.T, cc *grpc.ClientConn, inc, session uint64) (peerLink, *procv1.Hello, error) {
	ctx, cancel := context.WithCancel(t.Context())
	ctx = metadata.AppendToOutgoingContext(ctx, "braid-node", "b", "braid-incarnation", strconv.FormatUint(inc, 10),
		"braid-version", "2", "braid-session", strconv.FormatUint(session, 10))
	stream, err := procv1.NewNodeClient(cc).Link(ctx)
	if err == nil {
		var f *procv1.Frame
		if f, err = stream.Recv(); err == nil && len(f.GetEnvelopes()) == 1 {
			return peerLink{stream, cancel}, f.GetEnvelopes()[0].GetHello(), nil
		}
	}
	cancel()
	return peerLink{}, nil, cmp.Or(err, errors.New("not a Hello"))
}

// code waits for a to end the link and returns its status.
func (l peerLink) code() codes.Code {
	for {
		if _, err := l.stream.Recv(); err != nil {
			return status.Code(err)
		}
	}
}

// inbound is n's link from b.
func inbound(n *proc.Node) (proc.LinkInfo, bool) { return inboundFrom(n, "b") }

// inboundFrom is n's link from peer.
func inboundFrom(n *proc.Node, peer string) (proc.LinkInfo, bool) {
	for _, l := range n.Info().Links {
		if l.Peer.Name == peer && !l.Outbound {
			return l, true
		}
	}
	return proc.LinkInfo{}, false
}

// outbound is n's link to b, up.
func outbound(n *proc.Node) (proc.LinkInfo, bool) {
	for _, l := range n.Info().Links {
		if l.Peer.Name == "b" && l.Outbound && l.State == proc.LinkUp {
			return l, true
		}
	}
	return proc.LinkInfo{}, false
}

// peerServer is b's side of a's links, by hand: each Hello is hello, and the
// count of ended sessions each of a's dials carried goes to counts, if set.
// A link ends once a ends it, or drop is closed.
type peerServer struct {
	procv1.UnimplementedNodeServer
	hello  *procv1.Hello
	counts chan string
	drop   chan struct{}
}

func (p *peerServer) Link(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Frame]) error {
	if p.counts != nil {
		md, _ := metadata.FromIncomingContext(stream.Context())
		p.counts <- strings.Join(md.Get("braid-session"), ",")
	}
	if err := stream.Send(&procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_HELLO, Hello: p.hello}}}); err != nil {
		return err
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()
	select {
	case <-ended:
	case <-p.drop:
	}
	return nil
}

// toPeer is a Config whose dials to b reach p.
func toPeer(t *testing.T, p *peerServer) proc.Config {
	dial := inMemory(t, func(s grpc.ServiceRegistrar) { procv1.RegisterNodeServer(s, p) })
	return proc.Config{
		Resolver:    proc.StaticResolver{"b": "passthrough:///b"},
		DialOptions: func(string) []grpc.DialOption { return dial },
	}
}

// gate holds the first goroutine through it until it is opened.
type gate struct {
	once          sync.Once
	entered, gone chan struct{}
	open          func()
}

func newGate(t *testing.T) *gate {
	g := &gate{entered: make(chan struct{}), gone: make(chan struct{})}
	g.open = sync.OnceFunc(func() { close(g.gone) })
	t.Cleanup(g.open)
	return g
}

func (g *gate) pass() {
	if g != nil {
		g.once.Do(func() { close(g.entered); <-g.gone })
	}
}

// linkHooks counts a's link-ups with b and keeps why its sessions with b
// ended; up and down, if set, hold the first of each.
type linkHooks struct {
	up, down *gate
	ups      atomic.Int32
	mu       sync.Mutex
	downs    []error
}

// hooks are its methods, as Hooks.
func (h *linkHooks) hooks() proc.Hooks {
	return proc.Hooks{OnLinkUp: h.OnLinkUp, OnLinkDown: h.OnLinkDown}
}

func (h *linkHooks) OnLinkUp(peer proc.NodeID) {
	if peer.Name == "b" {
		h.ups.Add(1)
		h.up.pass()
	}
}

func (h *linkHooks) OnLinkDown(peer proc.NodeID, err error) {
	if peer.Name == "b" {
		h.mu.Lock()
		h.downs = append(h.downs, err)
		h.mu.Unlock()
		h.down.pass()
	}
}

func (h *linkHooks) ended() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.downs)
}

// tapHooks records what OnReceive and OnExit are told, and how often each
// message's Done runs.
type tapHooks struct {
	mu       sync.Mutex
	receives []proc.ReceiveInfo
	dones    map[proc.PID]int
	exits    map[proc.PID]tapExit
}

// hooks are its methods, as Hooks.
func (h *tapHooks) hooks() proc.Hooks { return proc.Hooks{OnReceive: h.OnReceive, OnExit: h.OnExit} }

type tapExit struct {
	info   proc.Info
	reason string
}

func newTapHooks() *tapHooks {
	return &tapHooks{dones: map[proc.PID]int{}, exits: map[proc.PID]tapExit{}}
}

func (h *tapHooks) OnReceive(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.receives = append(h.receives, r)
	return md, func(error) {
		h.mu.Lock()
		h.dones[r.PID]++
		h.mu.Unlock()
	}
}

func (h *tapHooks) OnExit(info proc.Info, reason string) {
	h.mu.Lock()
	h.exits[info.PID] = tapExit{info, reason}
	h.mu.Unlock()
}

// receivesOf is what OnReceive was told for pid.
func (h *tapHooks) receivesOf(pid proc.PID) []proc.ReceiveInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []proc.ReceiveInfo
	for _, r := range h.receives {
		if r.PID == pid {
			out = append(out, r)
		}
	}
	return out
}

// exitOf waits for to's exit on n, which must not have come yet, and
// returns where its reason comes.
func exitOf(t *testing.T, n *proc.Node, to proc.Target) <-chan string {
	t.Helper()
	ch := make(chan string, 1)
	go func() {
		reason, err := n.Wait(context.Background(), to)
		if err != nil {
			reason = err.Error()
		}
		ch <- reason
	}()
	synctest.Wait()
	return ch
}

// logRecords is a slog.Handler that keeps each record logged, at any level.
type logRecords struct {
	mu      sync.Mutex
	records []slog.Record
}

func (l *logRecords) Enabled(context.Context, slog.Level) bool { return true }
func (l *logRecords) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *logRecords) WithGroup(string) slog.Handler            { return l }
func (l *logRecords) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r.Clone())
	return nil
}

// messages is each record's message.
func (l *logRecords) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	msgs := make([]string, len(l.records))
	for i, r := range l.records {
		msgs[i] = r.Message
	}
	return msgs
}

// attrs is each record's attributes, their values as text, by key.
func (l *logRecords) attrs() []map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	all := make([]map[string]string, len(l.records))
	for i, r := range l.records {
		all[i] = map[string]string{}
		r.Attrs(func(a slog.Attr) bool {
			all[i][a.Key] = a.Value.String()
			return true
		})
	}
	return all
}

var toB = proc.Named[*testpb.Ping]("b", "x")
