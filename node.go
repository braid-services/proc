package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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

// Config configures a Node. Name, Resolver and Admit are required, and
// NewNode checks them. The node may call the functions and interfaces it
// holds from several goroutines at once.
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
	// Resolver maps peer names to addresses. Required.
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
	// It is required, since a peer that is let in may exit any process, and
	// claim any node name. AdmitAll admits every peer, for a network where
	// whoever reaches the server is trusted; elsewhere Admit checks what the
	// peer's credentials prove, as the mutual-TLS example does with its
	// verified certificate.
	Admit func(ctx context.Context, peer NodeID) (Policy, error)
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Hooks is the observability tap; nil means none.
	Hooks Hooks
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
	// link holds whatever the peer has not yet taken.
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
	// bound.
	MaxQueuedBytes int
}

// Node hosts processes and links to peers. It is a plain value the
// application constructs, registers on its gRPC server, starts and stops.
// Its methods may be called from any goroutine.
type Node struct {
	cfg   Config
	id    NodeID
	log   *slog.Logger
	hooks Hooks

	linkBound bound // Config.MaxQueued and MaxQueuedBytes, for messages and calls

	ctx    context.Context // parent of every process; cancelled first by Stop
	cancel context.CancelFunc
	dialWG sync.WaitGroup // finishDial goroutines; Stop waits for them

	nextID   atomic.Uint64
	nextRef  atomic.Uint64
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
	// atomic. Locks are taken in one order: an inbound link's mu, held while
	// it dispatches a frame and while it closes; mu, which Start takes while
	// it holds starting; a process's mu, one at a time. pendingMu, waitersMu and
	// a queue's mu are leaves: nothing is locked while one is held. No hook
	// or user code runs under mu or a process's mu (I23), so mu is let go
	// before a link closes or a peer is declared down. Deliveries, and sends
	// over a live link, only read, so they take mu shared.
	mu       sync.RWMutex
	procs    map[uint64]*proc    // this node's processes, by ID
	names    map[string]*proc    // this node's processes, by name (WithName)
	out      map[string]*outLink // per peer, the link this node sends on
	in       map[string]*inLink  // per peer, the link it sends this node on (see serveLink)
	dialing  map[string]*dialOp  // per peer, the dial under way, which its senders share
	backoff  map[string]*redial  // per peer whose last dial failed or link ended young
	dials    map[string]uint64   // per peer, the dialed links that went in (LinkInfo.Reconnects)
	newest   map[string]uint64   // per peer, the newest incarnation seen, never forgotten (see stale)
	epochs   map[string]uint64   // per peer, the sessions with it that ended (see supersede)
	lastIn   map[string]helloNo  // per peer, the inbound link that went in last (see serveLink)
	hellos   atomic.Uint64       // numbers the Hellos of inbound links
	members  map[string]Member   // what Membership reports up, by name (see Members)
	watched  chan struct{}       // closed once the Membership's watch ends; nil before Start
	stopping bool                // Stop began: no new processes
	stopped  bool                // links closed: no new links
	halted   chan struct{}       // closed once the first Stop returns
	// The work the first Stop begins (tearDown), which every Stop waits for,
	// each until its own ctx is done: each channel is closed once its part
	// is done, quiet and dialed only once the links are closed.
	taken  chan struct{} // the node is stopped, and its links taken from it to be closed
	gone   chan struct{} // the processes have exited
	quiet  chan struct{} // no change to links is under way, and the writers of the links Stop closed are quiet
	dialed chan struct{} // no dial is under way, and the calls still waiting have failed
	// settling counts, per peer, the changes to its links that were decided
	// under mu and are still being carried out: a teardown until the peer is
	// declared down, a new inbound link until it is announced. A new link
	// waits for none to be under way (settled, on mu), an inbound one in
	// serveLink and a dialed one in admit, so nothing the new session carries
	// overtakes the old session's Downs, and the old session's end fails
	// nothing that went on the new one.
	settling map[string]int
	// announcing counts, per peer, the sessions with it that began (see
	// linkUp) and are still being announced: the end of one is announced
	// only after it, so a peer's link events come up, down, in that order.
	announcing map[string]int
	// closing counts the outbound links outLost or a teardown dropped,
	// until each is closed and its writer quiet (closed): Stop waits for
	// their dead letters, which no new link does.
	closing int
	settled *sync.Cond     // on mu: broadcast as settling, announcing or closing falls, and by Stop
	wg      sync.WaitGroup // processes

	spawned, exited, deadLetters atomic.Uint64
}

// NewNode validates cfg and returns a node that is not yet started. It
// fails, with an error that names the field, when Name, Resolver or Admit is
// missing, Name is not as Config.Name says, MaxMessageSize is
// set below 64 KiB, or DialTimeout is negative.
func NewNode(cfg Config) (*Node, error) {
	if cfg.Name == "" || !validNode(cfg.Name) {
		return nil, errors.New("proc: Config.Name is required, printable ASCII with no space at either end, and at most 16 KiB")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("proc: Config.Resolver is required")
	}
	if cfg.Admit == nil {
		return nil, errors.New("proc: Config.Admit is required: it checks each peer's credentials, or AdmitAll admits every peer")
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
		hooks:    cfg.Hooks,
		ctx:      ctx,
		cancel:   cancel,
		procs:    map[uint64]*proc{},
		names:    map[string]*proc{},
		pending:  map[uint64]*pendingCall{},
		waiters:  map[uint64]chan<- string{},
		out:      map[string]*outLink{},
		in:       map[string]*inLink{},
		dialing:  map[string]*dialOp{},
		backoff:  map[string]*redial{},
		dials:    map[string]uint64{},
		newest:   map[string]uint64{},
		epochs:   map[string]uint64{},
		lastIn:   map[string]helloNo{},
		members:  map[string]Member{},
		settling: map[string]int{},
		starting: make(chan struct{}, 1),
		halted:   make(chan struct{}),
		taken:    make(chan struct{}),
		gone:     make(chan struct{}),
		quiet:    make(chan struct{}),
		dialed:   make(chan struct{}),

		announcing: map[string]int{},
	}
	n.settled = sync.NewCond(&n.mu)
	n.linkBound = bound{items: int64(cfg.MaxQueued), bytes: int64(cfg.MaxQueuedBytes)}
	n.log = cfg.Logger.With("node", cfg.Name)
	return n, nil
}

// Register mounts the braid.proc.v1.Node service on s. Call it before the server
// starts serving.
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
func (s linkServer) Link(stream grpc.BidiStreamingServer[procv1.Frame, procv1.Frame]) error {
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
	stopping := n.stopping
	n.mu.Unlock()
	if stopping {
		return ErrNodeStopped
	}
	if n.started.Load() != 0 {
		return nil
	}
	now := time.Now()
	if m := n.cfg.Membership; m != nil {
		watching, unwatch := context.WithCancel(n.ctx)
		stop := context.AfterFunc(ctx, unlabelled(unwatch)) // ctx bounds the Watch call too
		events, err := m.Watch(watching)
		late := !stop()
		if err != nil {
			unwatch()
			return fmt.Errorf("proc: membership: %w", err)
		}
		watched := make(chan struct{})
		n.mu.Lock()
		stopping = n.stopping
		if !late && !stopping {
			n.watched = watched
		}
		n.mu.Unlock()
		if late || stopping {
			// A watch given up, which Stop does not wait for: it ends, and
			// what it still reports is drained, with no hook run for it.
			unwatch()
			go unlabelled(func() {
				for range events {
				}
			})()
			if stopping {
				return ErrNodeStopped // Stop began while this watched
			}
			return fmt.Errorf("proc: membership: %w", context.Cause(ctx))
		}
		go unlabelled(func() {
			defer close(watched)
			n.watchMembers(events)
		})()
	}
	n.started.Store(now.UnixNano())
	return nil
}

// Stop asks every process to exit: its Context ends, and Receive returns
// context.Canceled, which, returned by the process's function, makes its
// exit reason ReasonShutdown. Stop waits for the processes until ctx is
// done, then closes every link. Watchers of this node's processes receive
// their Downs while the links are still up: every outbound link flushes, and
// is waited on until its peer ends it, or ctx is done. Calls still waiting
// then fail with ErrNodeStopped; no Hooks.OnLinkDown runs for the links Stop
// closes. A dial in flight completes within Config.DialTimeout and its link
// is discarded; Stop waits for it too, for the Membership's watch to end,
// which it does once Stop has begun (its member hooks may run as the links
// close), and for the end of a session already under way, its hooks run,
// until ctx is done.
//
// If ctx cuts any of these waits short, Stop returns its error once ctx is
// done and the node takes no new link. What it began goes on without it, on
// a goroutine of the node's, for as long as a process or a hook it waits
// for runs: the links close, one a hook holds once the hook returns, and
// then the calls still waiting fail. Any hook may still run after it
// returns: no hook runs on the node's goroutines after a Stop that returned
// nil. A call made while the first runs returns at once, with an error that
// matches ErrNodeStopped: it cannot say the node has stopped. A later call
// waits, until its own ctx is done, for what the first began and for what
// that left running, and returns nil on the same terms, even with a ctx
// done already. Stop waits for the node's processes and hooks, so none of
// them may call it: one that does waits for itself.
func (n *Node) Stop(ctx context.Context) error {
	giveUp := func() {}
	n.mu.Lock()
	again := n.stopping
	n.stopping = true
	watched := n.watched
	n.mu.Unlock()
	if again {
		select {
		case <-n.halted:
		default:
			// The caller may be a process the first Stop waits for.
			return fmt.Errorf("proc: stop: %w: another Stop is under way", ErrNodeStopped)
		}
	} else {
		defer close(n.halted)
		n.cancel()
		// Only once this Stop gives up are tearDown's waits cut short, so
		// one that returns nil has seen each part done.
		gaveUp, cancel := context.WithCancel(context.Background())
		defer cancel()
		giveUp = func() {
			cancel()
			<-n.taken // closeLinks takes the links under mu, which no user code holds
		}
		go unlabelled(func() { n.tearDown(gaveUp) })()
	}
	// Every Stop waits for the same work, so one its ctx cuts short leaves
	// nothing behind it waiting.
	for _, done := range []<-chan struct{}{n.gone, n.quiet, n.dialed, watched} {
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
		close(n.gone)
	})()
	wait(n.gone)
	shut := n.closeLinks(gaveUp)
	// A link that came up before the node stopped may still be announced
	// (OnLinkUp), and a session's end that began before may still be
	// carried out (OnLinkDown, dead letters), as may a link's writer that
	// its close cut short: no hook runs once Stop has returned. No new
	// change to links begins: the node has none.
	go unlabelled(func() {
		n.mu.Lock()
		for len(n.announcing) > 0 || len(n.settling) > 0 || n.closing > 0 {
			n.settled.Wait()
		}
		n.mu.Unlock()
		for _, written := range shut {
			<-written
		}
		close(n.quiet)
	})()
	wait(n.quiet)
	n.failCalls()
	// A dial that was in flight when the node stopped completes, and
	// finishDial discards its link: wait for it to let go of the node. One
	// that installed its link may still be announcing it, so every dial is
	// waited for, not only those under way.
	go unlabelled(func() {
		n.dialWG.Wait()
		close(n.dialed)
	})()
}

// closeLinks closes every link, for Stop: it flushes the outbound ones and
// waits for their writers until gaveUp is done. It returns, for each writer,
// the channel closed once it is quiet.
func (n *Node) closeLinks(gaveUp context.Context) (shut []<-chan struct{}) {
	n.mu.Lock()
	n.stopped = true
	outs, ins := n.out, n.in
	n.out, n.in = map[string]*outLink{}, map[string]*inLink{}
	n.mu.Unlock()
	close(n.taken)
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
	procs := slices.Collect(maps.Values(n.procs))
	n.mu.RUnlock()
	for _, p := range procs {
		p.failLocalCalls(ErrNodeStopped)
	}
}

// Whereis resolves a name registered on this node.
func (n *Node) Whereis(name string) (PID, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if p := n.names[name]; p != nil {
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
	if d := n.dialing[peer]; d != nil {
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
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.procs[pid.ID]
}

// lookup resolves a delivery target on this node. A PID from another
// incarnation resolves to nothing.
func (n *Node) lookup(pid PID, name string) *proc {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if name != "" {
		return n.names[name]
	}
	if pid.Incarnation != n.id.Incarnation {
		return nil
	}
	return n.procs[pid.ID]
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
