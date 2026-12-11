// Package proctest runs a proc cluster inside one test binary. Nodes talk
// over in-memory gRPC connections (bufconn), so a multi-node scenario,
// including a partition or a node dying, needs no sockets and no discovery
// service.
//
// Every node's Hooks end with one of the Cluster's own, which sets every
// field, so its nodes never run the paths of a node without hooks; Kill
// waits on its OnLinkDown.
//
// Its nodes dial a peer again at once after a dial to it failed
// (Config.DialBackoff is negative), so the send right after Heal or Restart
// reaches the peer. Set DialBackoff with WithConfig to test the backoff.
package proctest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
)

// Option configures a Cluster.
type Option func(*Cluster)

// WithHooks adds hs to every node's hooks, in order, after those of an
// earlier WithHooks.
func WithHooks(hs ...proc.Hooks) Option {
	return func(c *Cluster) { c.hooks = append(c.hooks, hs...) }
}

// WithLogger sets the logger every node uses. Default: discards.
func WithLogger(l *slog.Logger) Option { return func(c *Cluster) { c.logger = l } }

// WithConfig adjusts each node's Config before the node is created, each
// time it starts (including after Restart): a Membership, hooks for one node
// only. It runs after WithHooks and WithLogger have set theirs, so what it
// sets wins, whatever the order of the options. The Cluster then adds a
// hook of its own, which Kill waits on, after the node's Hooks.
// Config.DialOptions, as the Cluster sets it, reaches the other nodes
// through the simulated network, Partition included: to add options, call
// it from the function that replaces it.
func WithConfig(fn func(name string, cfg *proc.Config)) Option {
	return func(c *Cluster) { c.configure = append(c.configure, fn) }
}

// WithServices registers extra gRPC services on every node's server, such as
// an Inspector, each time the node starts (including after Restart).
func WithServices(fn func(n *proc.Node, s *grpc.Server)) Option {
	return func(c *Cluster) { c.services = append(c.services, fn) }
}

// Cluster is a set of nodes and the (simulated) network between them. Its
// methods may be called from any goroutine, but those that fail the test
// when a node is not as they need it (Node, Conn, Kill, Stop, Restart) only
// from the test's, as t.Fatal requires.
type Cluster struct {
	t         testing.TB
	hooks     []proc.Hooks
	logger    *slog.Logger
	services  []func(*proc.Node, *grpc.Server)
	configure []func(string, *proc.Config)

	mu    sync.Mutex
	nodes map[string]*member
	cut   map[[2]string]bool // {from, to}: dials refused
	conns map[string]*grpc.ClientConn
	incs  atomic.Uint64
}

type member struct {
	ln     *bufconn.Listener
	srv    *grpc.Server
	node   *proc.Node
	dead   bool
	killed bool                  // it dials no one: a crashed node sends nothing
	conns  map[net.Conn]struct{} // what it dialed and has not closed, for Kill to close; guarded by Cluster.mu
	// downs, by peer name, are closed when its session with the peer ends
	// (linkDowns); guarded by Cluster.mu.
	downs map[string][]chan struct{}
}

// running reports whether m, which may be nil, is a node that runs. Called
// with Cluster.mu held.
func (m *member) running() bool { return m != nil && !m.dead }

// stopTimeout bounds each node's Stop when the cluster stops it.
const stopTimeout = 2 * time.Second

// connTimeout bounds Restart's wait for Conn's connection to see the old
// server stop, which a Stop under way may hold up for its stopTimeout.
const connTimeout = 10 * time.Second

// linkDowns is the hook a Cluster adds after each node's own: it tells
// Kill that the node's session with a peer ended.
type linkDowns struct {
	c *Cluster
	m *member
}

// hooks are h's OnLinkDown, and a no-op in every other field.
func (h linkDowns) hooks() proc.Hooks {
	return proc.Hooks{
		OnSpawn:      func(proc.Info) {},
		OnExit:       func(proc.Info, string) {},
		OnSend:       func(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) { return md, nil },
		OnReceive:    func(_ proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) { return md, nil },
		OnDeadLetter: func(proc.PID, proc.PID, proto.Message, string) {},
		OnLinkUp:     func(proc.NodeID) {},
		OnLinkDown:   h.OnLinkDown,
		OnMemberUp:   func(proc.Member) {},
		OnMemberDown: func(proc.Member) {},
	}
}

func (h linkDowns) OnLinkDown(peer proc.NodeID, _ error) {
	h.c.mu.Lock()
	defer h.c.mu.Unlock()
	for _, ch := range h.m.downs[peer.Name] {
		close(ch)
	}
	delete(h.m.downs, peer.Name)
}

// linkDown returns a channel closed once m's session with peer ends, and a
// func that stops waiting for it.
func (c *Cluster) linkDown(m *member, peer string) (<-chan struct{}, func()) {
	ch := make(chan struct{})
	c.mu.Lock()
	defer c.mu.Unlock()
	m.downs[peer] = append(m.downs[peer], ch)
	return ch, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		m.downs[peer] = slices.DeleteFunc(m.downs[peer], func(x chan struct{}) bool { return x == ch })
	}
}

// New starts one node per name and stops them all when the test ends. A
// node that cannot start fails the test.
func New(t testing.TB, names ...string) *Cluster {
	return NewWith(t, nil, names...)
}

// NewWith is New with options. Cleanups that WithConfig and WithServices
// callbacks register run before the nodes stop.
func NewWith(t testing.TB, opts []Option, names ...string) *Cluster {
	t.Helper()
	c := &Cluster{
		t:      t,
		logger: slog.New(slog.DiscardHandler),
		nodes:  map[string]*member{},
		cut:    map[[2]string]bool{},
		conns:  map[string]*grpc.ClientConn{},
	}
	for _, o := range opts {
		o(c)
	}
	// Before any start, so the nodes started before one that fails stop too.
	t.Cleanup(func() {
		c.mu.Lock()
		members := slices.Collect(maps.Values(c.nodes))
		conns := slices.Collect(maps.Values(c.conns))
		c.mu.Unlock()
		for _, cc := range conns {
			_ = cc.Close()
		}
		for _, m := range members {
			stopMember(m, stopTimeout)
		}
	})
	for _, name := range names {
		c.start(name)
	}
	return c
}

// Resolver resolves node names of this cluster, for components that dial
// nodes themselves rather than through a node's Dial. Use it with
// [Cluster.DialOptions].
func (*Cluster) Resolver() proc.Resolver {
	return proc.ResolverFunc(func(_ context.Context, node string) (string, error) { return "passthrough:///" + node, nil })
}

// DialOptions reach the cluster's in-memory servers from outside any node:
// not subject to Partition, and dialing a node anew after Restart, which
// waits for Conn's connection alone (see Conn).
func (c *Cluster) DialOptions() []grpc.DialOption { return c.dialOptions("", nil) }

// dialOptions are the DialOptions of src, the node called from (or, with
// from empty, a client outside the cluster): see dialer.
func (c *Cluster) dialOptions(from string, src *member) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(c.dialer(from, src)),
	}
}

// Conn returns a client connection to the gRPC server of node name, for
// calling services registered with WithServices: the Cluster's, which closes
// it when the test ends. It is not subject to Partition, and it follows the
// node across Restart, which waits up to 10s for it to see the old server
// stop: a call made then dials the new node. A call made while the node was
// down leaves it backing off, as gRPC does after a failed dial: calls fail
// Unavailable until it dials again, but for one made with
// grpc.WaitForReady(true), which waits for it.
func (c *Cluster) Conn(name string) *grpc.ClientConn {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if cc := c.conns[name]; cc != nil {
		return cc
	}
	cc, err := grpc.NewClient("passthrough:///"+name, c.DialOptions()...)
	if err != nil {
		c.t.Fatal(err)
	}
	c.conns[name] = cc
	return cc
}

// Node returns the running node called name, and fails the test if there
// is none.
func (c *Cluster) Node(name string) *proc.Node {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.nodes[name]
	if !m.running() {
		c.t.Fatalf("proctest: no running node %q", name)
	}
	return m.node
}

// Partition cuts the network between a and b in both directions: existing
// links break (monitors fire Down{noconnection}) and new dials are refused
// until Heal.
func (c *Cluster) Partition(a, b string) {
	c.mu.Lock()
	c.cut[[2]string{a, b}] = true
	c.cut[[2]string{b, a}] = true
	// Whether each runs is read under the lock that Stop and Kill write it
	// under.
	ma, mb := c.nodes[a], c.nodes[b]
	upA, upB := ma.running(), mb.running()
	c.mu.Unlock()
	if upA {
		ma.node.Disconnect(b)
	}
	if upB {
		mb.node.Disconnect(a)
	}
}

// Heal lets a and b reach each other again.
func (c *Cluster) Heal(a, b string) {
	c.mu.Lock()
	delete(c.cut, [2]string{a, b})
	delete(c.cut, [2]string{b, a})
	c.mu.Unlock()
}

// Kill stops name abruptly, as a crash would: no Down{shutdown} reaches
// anyone; peers see their links break. Kill waits, up to 5s in all, until
// each peer linked to name has declared it down, its monitors fired and its
// calls failed, so the next send to name fails, and after Restart reaches
// the new node (dials are not backed off; see the package doc). It fails the
// test if name does not run.
func (c *Cluster) Kill(name string) {
	c.t.Helper()
	c.mu.Lock()
	m := c.nodes[name]
	if !m.running() {
		c.mu.Unlock()
		c.t.Fatalf("proctest: no running node %q", name)
	}
	m.dead, m.killed = true, true
	conns := slices.Collect(maps.Keys(m.conns))
	var peers []*member
	for _, other := range c.nodes {
		if other.running() {
			peers = append(peers, other)
		}
	}
	c.mu.Unlock()

	// A peer linked to name reports one link-down once it has torn the
	// links down, whoever notices first: its own side, or Disconnect below.
	var linked []<-chan struct{}
	for _, peer := range peers {
		down, stop := c.linkDown(peer, name)
		if slices.Contains(peersOf(peer.node), name) {
			linked = append(linked, down)
		} else {
			stop()
		}
	}

	// Its connections go first, including one a dial just made that its
	// node has not yet linked over.
	for _, conn := range conns {
		_ = conn.Close()
	}
	for _, peer := range peersOf(m.node) {
		m.node.Disconnect(peer)
	}
	stopMember(m, 100*time.Millisecond)
	for _, peer := range peers {
		peer.node.Disconnect(name)
	}
	await(linked)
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

// await waits for each of downs to close, for up to 5s in all: a peer that
// stops meanwhile announces no link-down.
func await(downs []<-chan struct{}) {
	timeout := time.After(5 * time.Second)
	for _, down := range downs {
		select {
		case <-down:
		case <-timeout:
			return
		}
	}
}

// Stop stops name gracefully, waiting up to 2s for it: watchers of its
// processes get their Downs, shutdown for a process that returns the error
// Receive gave it, or Down{noconnection} if a Partition breaks their link
// meanwhile. It fails the test if name does not run.
func (c *Cluster) Stop(name string) {
	c.t.Helper()
	c.mu.Lock()
	m := c.nodes[name]
	if !m.running() {
		c.mu.Unlock()
		c.t.Fatalf("proctest: no running node %q", name)
	}
	m.dead = true
	c.mu.Unlock()
	stopMember(m, stopTimeout)
}

// Restart starts a stopped or killed node again, with a new incarnation,
// and returns it. It starts it once Conn's connection to name, if any, has
// seen the old server stop, waiting up to 10s for that (see Conn). It fails
// the test if name runs, or cannot start.
func (c *Cluster) Restart(name string) *proc.Node {
	c.t.Helper()
	c.mu.Lock()
	m := c.nodes[name]
	if m.running() {
		c.mu.Unlock()
		c.t.Fatalf("proctest: node %q is running", name)
	}
	cc := c.conns[name]
	c.mu.Unlock()
	if cc != nil {
		// Ready only on the old server's transport, which a call would take.
		ctx, cancel := context.WithTimeout(context.Background(), connTimeout)
		cc.WaitForStateChange(ctx, connectivity.Ready)
		cancel()
	}
	return c.start(name)
}

func (c *Cluster) start(name string) *proc.Node {
	c.t.Helper()
	ln := bufconn.Listen(1 << 20)
	// A fixed window: gRPC's estimate of the link's bandwidth, which grows the
	// window otherwise, pings the dialer as data arrives (docs/DESIGN.md).
	srv := grpc.NewServer(grpc.InitialWindowSize(1<<20), grpc.InitialConnWindowSize(1<<20)) // as procserver's
	// The member exists before its node, so the node's dialer is bound to
	// this start of it, not to whatever runs under its name later.
	m := &member{ln: ln, srv: srv, downs: map[string][]chan struct{}{}}
	cfg := proc.Config{
		Admit:       proc.AdmitAll,
		Name:        name,
		Incarnation: c.incs.Add(1),
		Resolver:    c.Resolver(),
		DialOptions: func(string) []grpc.DialOption { return c.dialOptions(name, m) },
		Logger:      c.logger,
		Hooks:       slices.Clone(c.hooks), // each node's own, for WithConfig to change
		DialTimeout: 2 * time.Second,
		DialBackoff: -1,
	}
	for _, fn := range c.configure {
		fn(name, &cfg)
	}
	cfg.Hooks = append(cfg.Hooks, linkDowns{c: c, m: m}.hooks())
	node, err := proc.NewNode(cfg)
	if err != nil {
		srv.Stop()
		_ = ln.Close()
		c.t.Fatal(err)
	}
	node.Register(srv)
	for _, register := range c.services {
		register(node, srv)
	}
	go func() { _ = srv.Serve(ln) }()
	m.node = node
	if err := node.Start(context.Background()); err != nil {
		stopMember(m, stopTimeout) // it is in no list Cleanup stops
		c.t.Fatal(err)
	}
	c.mu.Lock()
	if c.nodes[name].running() {
		// A Restart that ran alongside this one got there first.
		c.mu.Unlock()
		stopMember(m, stopTimeout)
		c.t.Fatalf("proctest: node %q is running", name)
	}
	c.nodes[name] = m
	c.mu.Unlock()
	return node
}

func stopMember(m *member, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = m.node.Stop(ctx)
	m.srv.Stop()
	_ = m.ln.Close()
}

// dialer connects src, the node called from (or, with from empty, a client
// outside the cluster), to the node a dial names.
func (c *Cluster) dialer(from string, src *member) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, to string) (net.Conn, error) {
		c.mu.Lock()
		cut := c.cut[[2]string{from, to}]
		m := c.nodes[to]
		killed := src != nil && src.killed
		down := !m.running()
		c.mu.Unlock()
		switch {
		case killed:
			// Its processes exit as it stops, and would tell their callers
			// and watchers so; a crash tells no one.
			return nil, fmt.Errorf("proctest: %s was killed", from)
		case cut:
			return nil, fmt.Errorf("proctest: %s -> %s is partitioned", from, to)
		case down:
			return nil, errors.New("proctest: connection refused")
		}
		conn, err := m.ln.DialContext(ctx)
		if err != nil || src == nil {
			return conn, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if src.killed { // killed while this dial connected
			_ = conn.Close()
			return nil, fmt.Errorf("proctest: %s was killed", from)
		}
		if src.conns == nil {
			src.conns = map[net.Conn]struct{}{}
		}
		tc := &trackedConn{Conn: conn}
		tc.untrack = sync.OnceFunc(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			delete(src.conns, tc)
		})
		src.conns[tc] = struct{}{}
		return tc, nil
	}
}

// trackedConn is a connection a member dialed, which leaves the member's
// list when it closes.
type trackedConn struct {
	net.Conn
	untrack func()
}

func (c *trackedConn) Close() error {
	c.untrack()
	return c.Conn.Close()
}
