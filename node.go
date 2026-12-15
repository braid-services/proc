package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// lastIncarnation is the default incarnation this program picked last.
var lastIncarnation atomic.Uint64

// nextIncarnation is the current Unix time in nanoseconds, or one more than
// the incarnation picked last, if the clock has not moved past it: two nodes
// of one name started at the same instant must not share an incarnation.
func nextIncarnation() uint64 {
	for {
		last := lastIncarnation.Load()
		inc := max(uint64(time.Now().UnixNano()), last+1)
		if lastIncarnation.CompareAndSwap(last, inc) {
			return inc
		}
	}
}

// Config configures a Node. Name is required, and NewNode checks it and
// the rest. The node may call the functions and interfaces it holds from
// several goroutines at once.
type Config struct {
	// Name is the node's logical name; peers address it by this. It must be
	// printable ASCII, which the handshake's gRPC metadata carries, with no
	// space at either end, and at most 16 KiB.
	Name string
	// Incarnation distinguishes this start of the node from earlier ones,
	// and must grow with each start: a peer that has seen an incarnation of
	// the node refuses links from older ones for as long as it runs, so a
	// random or hashed one is refused whenever it comes out lower. Zero
	// picks the start time in Unix nanoseconds, made to grow within this
	// program; it grows across hosts as long as their clocks agree to within
	// the time between two starts. A node keeps a few hundred bytes for each
	// peer name it meets, for as long as it runs (see docs/DESIGN.md).
	Incarnation uint64
	// Resolver maps peer names to addresses. Nil knows no peer, as an
	// empty StaticResolver: every send to another node fails to dial. A
	// node that admits peers, or has a Membership, needs one, since its
	// replies go over its links to them, and NewNode refuses one without.
	Resolver Resolver
	// Names, if set, looks up the installation's global names, which Global
	// targets resolve through.
	Names Names
	// Membership, if set, is watched from Start: a peer that leaves the
	// cluster, or comes back as a newer incarnation, has its links dropped,
	// which fires Down{noconnection} for monitors across them and fails
	// pending calls. An older incarnation reported up is ignored.
	// StaticMembership lists a fixed cluster.
	Membership Membership
	// DialOptions gives the options for the connections to peer, its link's
	// and Dial's: credentials, keepalive, interceptors. Keepalive is what
	// turns a silent partition into a link error; set it here and on the
	// server, whose pings end a silent peer's link to this node, which is
	// what declares it down. The options may differ by peer: a TLS
	// ServerName of the peer's node name, or the credentials of another
	// installation, whose nodes present certificates of another CA. Nil
	// gives none, and gRPC then refuses to dial without transport
	// credentials.
	DialOptions func(peer string) []grpc.DialOption
	// Admit runs for every inbound link before it is accepted, with the
	// peer's transport credentials in ctx (grpc/peer) and the identity it
	// claims. An error refuses the link: the peer's dial fails with
	// PermissionDenied. Otherwise the Policy it returns judges everything the
	// peer asks over the link, for as long as the link lasts: messages,
	// calls, monitors and links, exits; a nil Policy lets everything through.
	// It runs on the server's goroutine for the link, before the Hello the
	// peer's dial waits for: one slower than the peer's DialTimeout fails
	// that dial.
	//
	// Nil refuses every peer, since a peer that is let in may exit any
	// process, and claim any node name. A node with peers, a Resolver or a
	// Membership, needs Admit, since their replies come over their links to
	// it, and NewNode refuses one without; a node alone needs none.
	// AdmitAll admits every peer, for a network where whoever reaches the
	// server is trusted; elsewhere Admit checks what the peer's credentials
	// prove, as the mutual-TLS example does with its verified certificate.
	Admit func(ctx context.Context, peer NodeID) (Policy, error)
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Hooks are the observability taps, run in order; none is no tap.
	Hooks []Hooks
	// DialTimeout bounds a dial: resolving the peer, connecting, and the
	// handshake. A send that waits for a dial waits at most this long, as
	// long as the Resolver and any interceptors in DialOptions honour their
	// ctx. Default 5s; NewNode refuses a negative one.
	DialTimeout time.Duration
	// DialBackoff is the longest a node waits before dialing a peer again
	// once dials to it have failed, or a link to it ended within
	// DialTimeout of coming up. Meanwhile everything routed to the peer
	// fails at once with ErrNoConnection, and a Monitor gets
	// Down{noconnection}; one send dials again after each wait, which starts
	// at a 32nd of DialBackoff and doubles. Membership reporting the peer
	// up, Disconnect, or a link the peer opens ends the wait (see
	// docs/DESIGN.md). Default 5s; negative dials again at once.
	DialBackoff time.Duration
	// MaxQueued bounds the link to each peer: while it holds this many
	// envelopes not yet written (LinkInfo.Queued), a message or a call to
	// the peer fails at once with a *LinkError whose Err is ErrLinkBusy and
	// whose Unsent is set, so sending it again later cannot deliver it
	// twice. Each peer has a link of its own, so a peer that cannot keep up
	// refuses only what is sent to it. Replies, Downs, monitors and exits
	// are queued regardless, and count: the peer waits for a reply or a
	// Down, and a refused one would have to cut its link to this node. Zero,
	// the default, is no bound: a send never fails for a slow peer, and the
	// link holds whatever the peer has not yet taken. NewNode refuses a
	// negative one.
	MaxQueued int
	// MaxMessageSize is the largest message this node sends a peer, encoded,
	// metadata included. Every peer's server must take it, through its
	// grpc.MaxRecvMsgSize, or it ends the link the message came on, and with
	// it every call and monitor there. A message or a call that encodes
	// larger fails at once with ErrTooLarge, and is never sent; a reply that
	// large reaches its caller as ErrTooLarge instead. Local sends are not
	// limited. Default 4 MiB, gRPC's own limit; at least 64 KiB. To raise it,
	// raise grpc.MaxRecvMsgSize on every node's server first.
	MaxMessageSize int
	// MaxQueuedBytes bounds the link to each peer as MaxQueued does, by the
	// bytes of the message bodies it holds (LinkInfo.QueuedBytes, counted as
	// Bytes is): a message or a call fails while they come to this much, so
	// the last one taken can carry the link past it. Zero, the default, is no
	// bound; NewNode refuses a negative one.
	MaxQueuedBytes int
}

// phase is where a node is in its life, under n.mu. It only moves on.
type phase uint8

const (
	phaseOpen     phase = iota // processes spawn, links go in
	phaseStopping              // Stop began: no new processes
	phaseStopped               // the links are taken to be closed: no new links
)

// teardown is the work the first Stop begins (tearDown), which every Stop
// waits for, each until its own ctx is done. Each channel is closed once,
// when its part is done: gone, taken, quiet and dialed in that order, unless
// the first Stop gives up, which stops tearDown waiting for each; halted
// once the first Stop returns.
type teardown struct {
	gone   chan struct{} // the processes have exited
	taken  chan struct{} // the node is stopped, and its links taken from it to be closed
	quiet  chan struct{} // no change to links is under way, and the writers of the links Stop closed are quiet
	dialed chan struct{} // no dial is under way, and the calls still waiting have failed
	halted chan struct{} // the first Stop returned
}

// Node hosts processes and links to peers. It is a plain value the
// application constructs, registers on its gRPC server, starts and stops.
// Its methods may be called from any goroutine.
type Node struct {
	cfg   Config
	id    NodeID
	log   *slog.Logger
	hooks hooks

	linkBound bound // Config.MaxQueued and MaxQueuedBytes, for messages and calls

	ctx    context.Context // parent of every process; cancelled first by Stop
	cancel context.CancelFunc
	dialWG sync.WaitGroup // finishDial goroutines; Stop waits for them

	nextID   atomic.Uint64
	nextRef  atomic.Uint64
	replies  sync.Pool     // chan callResult, capacity 1 and empty: what callLocal waits on
	made     sync.Pool     // *madeCall, zero
	started  atomic.Int64  // unix nanos, 0 before Start succeeds
	starting chan struct{} // holds the one Start under way; capacity 1

	// pending is the calls waiting for an answer from a peer. pendingMu
	// guards it, and nothing is locked while pendingMu is held: every such
	// call takes it twice, and shares it with no one else's state. A call to
	// a process of this node is not in it (see callLocal).
	pendingMu sync.Mutex
	pending   map[uint64]*pendingCall

	// waiters is who waits on a process of this node from outside any
	// process (Wait), by the ref of its watch: a Down to the node's own PID
	// answers it. waitersMu is a leaf, like pendingMu.
	waitersMu sync.Mutex
	waiters   map[uint64]chan<- string

	// mu guards the fields below, through closing, but hellos, which is
	// atomic, and stop, set in NewNode, whose channels only the first Stop
	// closes. Locks are taken in one order: an inbound link's mu, held while
	// it dispatches a frame and while it closes; mu, which Start takes while
	// it holds starting; a process's mu, one at a time. pendingMu, waitersMu and
	// a queue's mu are leaves: nothing is locked while one is held. No hook
	// or user code runs under mu or a process's mu (I23), so mu is let go
	// before a link closes or a peer is declared down. Sends over a live
	// link find it in outs, and deliveries their process in procs or names,
	// which take no lock to read.
	mu      sync.RWMutex
	procs   procTable             // this node's processes, by ID
	exited  uint64                // processes removed from procs
	names   registry              // this node's processes, by name (WithName)
	peers   map[string]*peerState // per peer name, its links, its dial and its sessions (see peerState)
	hellos  atomic.Uint64         // numbers the Hellos of inbound links
	members map[string]Member     // what Membership reports up, by name (see Members)
	watched chan struct{}         // closed once the Membership's watch ends; nil before Start
	phase   phase                 // only moves on: open, stopping, stopped
	stop    teardown              // what the first Stop began, which every Stop waits for
	// closing counts the outbound links outLost or a teardown dropped,
	// until each is closed and its writer quiet (closed): Stop waits for
	// their dead letters, which no new link does.
	closing int
	settled *sync.Cond     // on mu: broadcast as settling, announcing or closing falls, and by Stop
	wg      sync.WaitGroup // processes

	// outs is each peer's out link, a copy that setOut replaces under mu
	// whenever one changes, and nil once the node stopped: a send reads it
	// with no lock.
	outs atomic.Pointer[map[string]*outLink]

	deadLetters atomic.Uint64
}

// NewNode validates cfg and returns a node that is not yet started. It
// fails, with an error that names the field, if
//   - Name is missing;
//   - Name is not as [Config.Name] says;
//   - Admit is unset, and Resolver or Membership set;
//   - Resolver is unset, and Admit or Membership set;
//   - MaxMessageSize is set below 64 KiB;
//   - DialTimeout, MaxQueued or MaxQueuedBytes is negative.
func NewNode(cfg Config) (*Node, error) {
	if cfg.Name == "" || !validNode(cfg.Name) {
		return nil, errors.New("proc: Config.Name is required, printable ASCII with no space at either end, and at most 16 KiB")
	}
	if cfg.MaxMessageSize != 0 && cfg.MaxMessageSize < minMessageSize {
		return nil, fmt.Errorf("proc: Config.MaxMessageSize is %d, less than %d", cfg.MaxMessageSize, minMessageSize)
	}
	if cfg.DialTimeout < 0 {
		return nil, fmt.Errorf("proc: Config.DialTimeout is %v, negative", cfg.DialTimeout)
	}
	if cfg.MaxQueued < 0 || cfg.MaxQueuedBytes < 0 {
		return nil, fmt.Errorf("proc: Config.MaxQueued is %d and MaxQueuedBytes %d: neither may be negative", cfg.MaxQueued, cfg.MaxQueuedBytes)
	}
	if cfg.Admit == nil && (cfg.Resolver != nil || cfg.Membership != nil) {
		return nil, errors.New("proc: Config.Admit is unset, and a node with a Resolver or a Membership needs it: its peers' replies come over their links to it; proc.AdmitAll trusts the network")
	}
	if cfg.Resolver == nil && cfg.Admit != nil { // a Membership's node has an Admit by now
		return nil, errors.New("proc: Config.Resolver is unset, and a node that admits peers needs it: its replies go over its links to them; proc.StaticResolver names their addresses")
	}
	if cfg.Resolver == nil {
		cfg.Resolver = StaticResolver{}
	}
	if cfg.Incarnation == 0 {
		cfg.Incarnation = nextIncarnation()
	}
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	cfg.DialTimeout = cmp.Or(cfg.DialTimeout, 5*time.Second)
	cfg.DialBackoff = cmp.Or(cfg.DialBackoff, 5*time.Second)
	cfg.MaxMessageSize = cmp.Or(cfg.MaxMessageSize, 4<<20)
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:      cfg,
		id:       NodeID{Name: cfg.Name, Incarnation: cfg.Incarnation},
		hooks:    newHooks(cfg.Hooks),
		ctx:      ctx,
		cancel:   cancel,
		pending:  map[uint64]*pendingCall{},
		waiters:  map[uint64]chan<- string{},
		peers:    map[string]*peerState{},
		members:  map[string]Member{},
		starting: make(chan struct{}, 1),
		stop: teardown{
			gone:   make(chan struct{}),
			taken:  make(chan struct{}),
			quiet:  make(chan struct{}),
			dialed: make(chan struct{}),
			halted: make(chan struct{}),
		},
	}
	n.settled = sync.NewCond(&n.mu)
	n.procs.mu, n.names.mu = &n.mu, &n.mu
	n.procs.resize() // its first table, empty
	n.outs.Store(&map[string]*outLink{})
	n.linkBound = bound{items: int64(cfg.MaxQueued), bytes: int64(cfg.MaxQueuedBytes)}
	n.log = cfg.Logger.With("node", cfg.Name)
	return n, nil
}

// Register mounts the braid.proc.v1.Node service on s. Call it before the server
// starts serving. Fix the server's flow-control windows, as procserver does
// (grpc.InitialWindowSize and grpc.InitialConnWindowSize, 1 MiB each):
// docs/DESIGN.md says why.
func (n *Node) Register(s grpc.ServiceRegistrar) {
	procv1.RegisterNodeServer(s, linkServer{n: n})
}

// linkServer is the braid.proc.v1.Node service. It is a type of its own so that
// Node's API does not carry the generated server's methods.
type linkServer struct {
	procv1.UnimplementedNodeServer
	n *Node
}

// Link serves one inbound link; see serveLink.
func (s linkServer) Link(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Hello]) error {
	return s.n.serveLink(stream)
}

// ID is the node's name and incarnation.
func (n *Node) ID() NodeID { return n.id }

// PID is the node's own pseudo-process (ID 0): the sender of messages sent
// from outside any process.
func (n *Node) PID() PID { return PID{Node: n.id.Name, Incarnation: n.id.Incarnation} }

// Start watches Config.Membership, when it is set, and records when the
// node started (NodeInfo.StartedAt). Processes may be spawned before Start
// and run at once, and links work before it too. ctx bounds it, the
// Membership's Watch included: a Watch that fails, or ctx ending first,
// fails Start. A call after one that succeeded
// does nothing, and one after one that failed tries again; concurrent calls
// wait for the one in progress, each until its own ctx is done; once Stop
// has begun, Start fails with ErrNodeStopped, whether or not one succeeded.
func (n *Node) Start(ctx context.Context) error {
	// A free slot is taken even with ctx done: a select of both would pick
	// at random, and a Start after one that succeeded must do nothing.
	select {
	case n.starting <- struct{}{}:
	default:
		select {
		case n.starting <- struct{}{}:
		case <-ctx.Done():
			return fmt.Errorf("proc: start: %w", context.Cause(ctx))
		}
	}
	defer func() { <-n.starting }()
	n.mu.Lock()
	stopping := n.phase != phaseOpen
	n.mu.Unlock()
	if stopping {
		return ErrNodeStopped
	}
	if n.started.Load() != 0 {
		return nil
	}
	if err := context.Cause(ctx); err != nil {
		return fmt.Errorf("proc: start: %w", err)
	}
	now := time.Now()
	if m := n.cfg.Membership; m != nil {
		if err := n.watchMembership(ctx, m); err != nil {
			return err
		}
	}
	n.started.Store(now.UnixNano())
	return nil
}

// Stop stops the node, in this order:
//   - Every process is asked to exit: its Context ends, and Receive returns
//     context.Canceled, which, returned by its function, makes its exit
//     reason [ReasonShutdown]. Stop waits for the processes to exit.
//   - Every link closes. Each outbound link flushes first, so that watchers
//     on peers get the Downs of this node's processes, and is waited on
//     until its peer ends it. No [Hooks].OnLinkDown runs for these links.
//   - Calls still waiting fail with [ErrNodeStopped].
//
// Stop also waits for a dial in flight, which completes within
// [Config.DialTimeout] and whose link is discarded; for the Membership's
// watch to end, which it does once Stop has begun, its member hooks perhaps
// running as the links close; and for the end of a session already under
// way, its hooks run. No wait lasts past ctx's end.
//
// If ctx cuts a wait short, Stop returns ctx's error, and the node takes no
// new link. What Stop began goes on, on a goroutine of the node's, while a
// process or a hook it waits for still runs: the links close, one a hook
// holds once the hook returns, then the calls still waiting fail. Hooks may
// run after such a Stop returns; none runs on the node's goroutines after a
// Stop that returned nil.
//
// A Stop called while the first runs returns at once, with an error that
// matches [ErrNodeStopped]: it cannot say the node has stopped. A later one
// waits, until its own ctx is done, for what the first began and what that
// left running, and returns nil on the same terms, even with a ctx done
// already. No process or hook may call Stop: Stop waits for them, so it
// would wait for itself.
func (n *Node) Stop(ctx context.Context) error {
	giveUp := func() {}
	n.mu.Lock()
	again := n.phase != phaseOpen
	n.phase = max(n.phase, phaseStopping)
	watched := n.watched
	n.mu.Unlock()
	if again {
		select {
		case <-n.stop.halted:
		default:
			// The caller may be a process the first Stop waits for.
			return fmt.Errorf("proc: stop: %w: another Stop is under way", ErrNodeStopped)
		}
	} else {
		defer close(n.stop.halted)
		// Mark the mail each process may take before its ctx ends. None is
		// admitted any more (phase).
		n.mu.RLock()
		procs := n.procs.all()
		n.mu.RUnlock()
		for _, p := range procs {
			p.mbox.markExit()
		}
		n.cancel()
		for _, p := range procs {
			p.cancel(context.Canceled) // even if the node's cancellation has yet to reach it
			p.mbox.signal()
		}
		// Only once this Stop gives up are tearDown's waits cut short, so
		// one that returns nil has seen each part done.
		gaveUp, cancel := context.WithCancel(context.Background())
		defer cancel()
		giveUp = func() {
			cancel()
			<-n.stop.taken // closeLinks takes the links under mu, which no user code holds
		}
		go unlabelled(func() { n.tearDown(gaveUp) })()
	}
	// Every Stop waits for the same work, so one its ctx cuts short leaves
	// nothing behind it waiting.
	for _, done := range []<-chan struct{}{n.stop.gone, n.stop.quiet, n.stop.dialed, watched} {
		if done == nil {
			continue // no Membership watched
		}
		select {
		case <-done:
			continue // done already, whatever ctx says
		default:
		}
		select {
		case <-done:
		case <-ctx.Done():
			giveUp()
			return fmt.Errorf("proc: stop: %w", ctx.Err())
		}
	}
	return nil
}

// Stopped is closed once the first Stop has returned, and stays open until
// then (I40). After a Stop that returned nil no hook runs on the node's
// goroutines (I11), so what follows the node's events from outside, such as
// a stream of them, has had the last; after one its ctx cut short, hooks
// may still run.
func (n *Node) Stopped() <-chan struct{} { return n.stop.halted }

// tearDown is the work the first Stop begins, on a goroutine of its own,
// since closing a link waits for a hook that holds it. gaveUp, done once
// that Stop has given up, bounds each of its waits, never what it does.
func (n *Node) tearDown(gaveUp context.Context) {
	// wait waits for done, unless Stop has given up.
	wait := func(done <-chan struct{}) {
		select {
		case <-done:
		case <-gaveUp.Done():
		}
	}
	go unlabelled(func() {
		n.wg.Wait()
		close(n.stop.gone)
	})()
	wait(n.stop.gone)
	shut := n.closeLinks(gaveUp)
	// A link that came up before the node stopped may still be announced
	// (OnLinkUp), and a session's end that began before may still be
	// carried out (OnLinkDown, dead letters), as may a link's writer that
	// its close cut short: no hook runs once Stop has returned. No new
	// change to links begins: the node has none.
	go unlabelled(func() {
		n.mu.Lock()
		for n.unsettled() || n.closing > 0 {
			n.settled.Wait()
		}
		n.mu.Unlock()
		for _, written := range shut {
			<-written
		}
		close(n.stop.quiet)
	})()
	wait(n.stop.quiet)
	n.failCalls()
	// A dial that was in flight when the node stopped completes, and
	// finishDial discards its link: wait for it to let go of the node. One
	// that installed its link may still be announcing it, so every dial is
	// waited for, not only those under way.
	go unlabelled(func() {
		n.dialWG.Wait()
		close(n.stop.dialed)
	})()
}

// closeLinks closes every link, for Stop: it flushes the outbound ones and
// waits for their writers until gaveUp is done. It returns, for each writer,
// the channel closed once it is quiet.
func (n *Node) closeLinks(gaveUp context.Context) (shut []<-chan struct{}) {
	n.mu.Lock()
	n.phase = phaseStopped
	var outs []*outLink
	var ins []*inLink
	for _, p := range n.peers {
		if p.out != nil {
			outs = append(outs, p.out)
		}
		if p.in != nil {
			ins = append(ins, p.in)
		}
		p.out, p.in = nil, nil
	}
	n.outs.Store(nil)
	n.mu.Unlock()
	close(n.stop.taken)
	n.settled.Broadcast() // a dial or a link waiting for a peer's links to settle gives up
	// Let the Down{shutdown} envelopes reach their peers before the links go:
	// every link flushes at once, then each is waited for.
	for _, l := range outs {
		if l.written != nil {
			shut = append(shut, l.written)
		}
		l.shutdown()
	}
	for _, l := range outs {
		l.finish(gaveUp)
	}
	for _, l := range ins {
		l.close()
	}
	return shut
}

// failCalls fails the calls of this node's callers still waiting when Stop
// has closed the links. They may have been handled.
func (n *Node) failCalls() {
	// Calls waiting on a peer will get no answer, and nothing declares the
	// peers down any more.
	n.pendingMu.Lock()
	pending := n.pending
	n.pending = map[uint64]*pendingCall{}
	n.pendingMu.Unlock()
	for _, pc := range pending {
		pc.ch <- callResult{err: ErrNodeStopped}
	}
	// So will local calls still open on processes that outlived the wait.
	n.mu.RLock()
	procs := n.procs.all()
	n.mu.RUnlock()
	for _, p := range procs {
		p.failLocalCalls(ErrNodeStopped)
	}
}

// Whereis resolves a name registered on this node.
func (n *Node) Whereis(name string) (PID, bool) {
	if p := n.names.load(name); p != nil {
		return p.pid, true
	}
	return PID{}, false
}

// Disconnect drops every link with peer, and a dial to it under way, as if
// the network had, and forgets that dials to it failed (Config.DialBackoff).
// It keeps the newest incarnation of peer this node has seen, so an older
// one stays refused (see Config.Incarnation). Monitors across it fire
// Down{noconnection} and pending calls fail, as do sends waiting for the
// dial; the next send dials again. It reports whether there was a link to
// drop; if so, the peer is declared down before it returns, monitors' Downs
// queued, calls failed and Hooks.OnLinkDown run on the caller's goroutine.
func (n *Node) Disconnect(peer string) bool {
	n.mu.Lock()
	n.forget(peer)
	if d := n.known(peer).dialing; d != nil {
		d.disconnected = true
	}
	out, in := n.takeLinks(peer)
	n.mu.Unlock()
	if out == nil && in == nil {
		return false
	}
	n.linksLost(out, in, errDisconnected)
	return true
}

// Dial opens a connection to peer's gRPC server as the node reaches it,
// through Config.Resolver and with Config.DialOptions, credentials and all:
// for a service registered there beside proc's own, the peer's Inspector
// say. ctx bounds resolving peer's address. The connection is the caller's
// to close; the node's links do not use it.
func (n *Node) Dial(ctx context.Context, peer string) (*grpc.ClientConn, error) {
	addr, err := n.cfg.Resolver.Resolve(ctx, peer)
	if err != nil {
		return nil, err
	}
	return grpc.NewClient(addr, n.dialOptions(peer)...)
}

// dialOptions are Config.DialOptions for peer, none if it is nil.
func (n *Node) dialOptions(peer string) []grpc.DialOption {
	if n.cfg.DialOptions == nil {
		return nil
	}
	return n.cfg.DialOptions(peer)
}

func (n *Node) local(pid PID) *proc {
	if pid.Node != n.id.Name || pid.Incarnation != n.id.Incarnation {
		return nil
	}
	return n.procs.load(pid.ID)
}

// lookup resolves a delivery target on this node. A PID from another
// incarnation resolves to nothing.
func (n *Node) lookup(pid PID, name string) *proc {
	if name != "" {
		return n.names.load(name)
	}
	if pid.Incarnation != n.id.Incarnation {
		return nil
	}
	return n.procs.load(pid.ID)
}

// registry holds the node's processes by name. It is written under Node.mu,
// and a delivery reads it with no lock: a process found exited under its mu
// has left it, since terminate deletes it before it lets go of that lock,
// and a sync.Map's load sees what was deleted before it.
type registry struct {
	mu *sync.RWMutex // Node.mu
	m  sync.Map      // name to *proc
}

// load is what k holds, read with no lock when it holds something. spawn
// and terminate write procs and names one after the other, under mu: a miss
// waits for such a write to finish and reads again, so neither is seen
// changed without the other. Not under mu.
func (r *registry) load(k string) *proc {
	if p := r.get(k); p != nil { //nomutant:conditionals-negation reading hits under mu rather than misses keeps the maps in step too, only slower
		return p
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.get(k)
}

// get is what k holds as the map has it, which under mu is the registry's.
func (r *registry) get(k string) *proc {
	v, _ := r.m.Load(k)
	p, _ := v.(*proc)
	return p
}

// store registers p under k, which holds none. Under Node.mu.
func (r *registry) store(k string, p *proc) { r.m.Store(k, p) }

// delete removes what k holds, if anything. Under Node.mu.
func (r *registry) delete(k string) { r.m.Delete(k) }

// procTable holds the node's processes by ID, each in the first slot,
// wrapping, that was free when it was spawned from its ID's: the ID times
// spread. IDs are never reused, so a slot an exit frees holds gone, which a
// later spawn may take.
// It is written under Node.mu and read as a registry is: a table replaced
// since its reader loaded it holds only processes that were registered as
// the read began, or have exited since, which their mu says.
type procTable struct {
	mu    *sync.RWMutex                          // Node.mu
	slots atomic.Pointer[[]atomic.Pointer[proc]] // a power of two long, at least a quarter nil
	len   int                                    // processes held, under mu
	used  int                                    // slots not nil, under mu
}

// spread is 2^64 over the golden ratio. Odd, so only IDs equal modulo a
// table's length share a slot, it lays IDs handed out in order evenly over
// the table rather than in a run that a later ID would probe through.
const spread = 0x9e3779b97f4a7c15

// slotsFor is the length of a table built for n processes: over four slots
// each, and at least 64.
func slotsFor(n int) int { return max(64, 1<<bits.Len(uint(4*n))) }

// gone marks a slot whose process has exited.
var gone = &proc{}

// load is the process with ID id, read with no lock when it is found. As
// registry.load does, a miss waits for a write under mu to finish and reads
// again. Not under mu.
func (t *procTable) load(id uint64) *proc {
	if p := t.get(id); p != nil { //nomutant:conditionals-negation reading hits under mu rather than misses keeps the maps in step too, only slower
		return p
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.get(id)
}

// get is the process with ID id as the table has it, which under mu is the
// node's.
func (t *procTable) get(id uint64) *proc {
	_, p := find(*t.slots.Load(), id)
	return p
}

// find is the slot of s that holds the process with ID id, and the process,
// or nil and nil. A nil slot ends the search: every process sits before
// the first nil slot from its ID's.
func find(s []atomic.Pointer[proc], id uint64) (*atomic.Pointer[proc], *proc) {
	for i := id * spread; ; i++ {
		slot := &s[i&uint64(len(s)-1)]
		switch p := slot.Load(); {
		case p == nil:
			return nil, nil
		case p.pid.ID == id && p != gone:
			return slot, p
		}
	}
}

// store registers p, whose ID no process held. Under Node.mu.
func (t *procTable) store(p *proc) {
	if (t.used+1)*4 > len(*t.slots.Load())*3 {
		t.resize()
	}
	if put(*t.slots.Load(), p) {
		t.used++
	}
	t.len++
}

// put places p in the first slot from its ID's that is nil or gone, and
// says whether it was nil.
func put(s []atomic.Pointer[proc], p *proc) bool {
	for i := p.pid.ID * spread; ; i++ {
		slot := &s[i&uint64(len(s)-1)]
		switch slot.Load() {
		case nil:
			slot.Store(p)
			return true
		case gone:
			slot.Store(p)
			return false
		}
	}
}

// delete removes the process with ID id, if the table holds it. Under
// Node.mu.
func (t *procTable) delete(id uint64) {
	s := *t.slots.Load()
	slot, _ := find(s, id)
	if slot == nil {
		return
	}
	slot.Store(gone)
	t.len--
	if slotsFor(t.len)*4 <= len(s) {
		t.resize()
	}
}

// resize moves the processes to a new table of slotsFor them, which drops
// the slots gone holds. Under Node.mu.
func (t *procTable) resize() {
	s := make([]atomic.Pointer[proc], slotsFor(t.len))
	for _, p := range t.all() {
		put(s, p)
	}
	t.slots.Store(&s)
	t.used = t.len
}

// all is every process registered, as Node.mu, held, keeps them.
func (t *procTable) all() []*proc {
	ps := make([]*proc, 0, t.len)
	if s := t.slots.Load(); s != nil {
		for i := range *s {
			if p := (*s)[i].Load(); p != nil && p != gone {
				ps = append(ps, p)
			}
		}
	}
	return ps
}

// ---------- messaging from outside a process ----------

// Exit asks a process anywhere to terminate with reason: its Context ends,
// with an *ExitError, which Receive returns, and when its function returns it
// exits with reason, whatever the function returned. An exit is never
// trapped (see Process.SetTrapExit). One to a process that does not exist, or
// that a peer's Policy refuses, is dropped. As for Addr.Send, ctx bounds
// only the wait for a connection to a peer this node has no link to yet,
// and an error says the exit was not sent.
func (n *Node) Exit(ctx context.Context, to Target, reason string) error {
	return n.exit(ctx, n.PID(), to, reason)
}
