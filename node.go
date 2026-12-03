package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/emptypb"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Resolver turns a node name into an address grpc can dial. Resolve must
// return once ctx is done: that is what bounds a dial by Config.DialTimeout.
type Resolver interface {
	Resolve(ctx context.Context, node string) (addr string, err error)
}

// Member is one incarnation of a node, as the cluster knows it.
type Member struct {
	Name        string
	Incarnation uint64
	Addr        string            // where peers dial it: its Config.Advertise
	Metadata    map[string]string // its Config.Metadata; not to be modified
}

// Registrar publishes a node to the cluster, so that peers resolve it and
// Membership reports it.
type Registrar interface {
	// Register returns once self is published, and keeps it published
	// until withdraw is called. Start calls Register; Stop calls withdraw
	// last, after the node's processes have exited and their Down notices
	// have reached its peers. An error must leave self unpublished: Start
	// may call Register again.
	Register(ctx context.Context, self Member) (withdraw func(context.Context) error, err error)
}

// Membership is the cluster's authoritative view of which nodes are alive.
// Links notice a dead peer by themselves, but only as fast as keepalive
// allows and not at all behind a half-open connection; Membership (an etcd
// lease expiring, say) settles it.
type Membership interface {
	// Watch reports members joining and leaving until ctx is done, then
	// closes the channel, which Stop waits for.
	Watch(ctx context.Context) (<-chan MemberEvent, error)
}

// MemberEvent is a member joining (Up) or leaving the cluster. A leaving
// member with Incarnation 0 means whichever incarnation it was; a joining
// one, an incarnation not known.
type MemberEvent struct {
	Member Member
	Up     bool
}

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

// ResolverFunc adapts a function to Resolver.
type ResolverFunc func(ctx context.Context, node string) (string, error)

func (f ResolverFunc) Resolve(ctx context.Context, node string) (string, error) { return f(ctx, node) }

// StaticResolver is a fixed node -> address map.
type StaticResolver map[string]string

func (s StaticResolver) Resolve(_ context.Context, node string) (string, error) {
	if addr, ok := s[node]; ok {
		return addr, nil
	}
	return "", fmt.Errorf("proc: unknown node %q", node)
}

// Config configures a Node. Name, Resolver and Admit are required.
type Config struct {
	// Name is the node's logical name; peers address it by this.
	Name string
	// Advertise is the address peers dial to reach this node's gRPC server.
	// It is only informational to the core (NodeInfo, Hello); a Registrar
	// publishes it.
	Advertise string
	// Incarnation distinguishes this start of the node from earlier ones,
	// and must grow with each start: a peer that has seen an incarnation of
	// the node refuses links from older ones, so that an instance that was
	// replaced, and still runs, cannot take the links of its replacement.
	// The peer refuses them for as long as it runs, whatever its Membership
	// reports: a random or hashed Incarnation would be refused whenever it
	// came out lower than the last one. So a node keeps, for each peer name
	// it meets, the newest incarnation and a count of ended sessions while
	// it runs: a few dozen bytes a name, which add up over a long run where
	// node names change with each start. Zero picks the current
	// Unix time in nanoseconds, which grows as long as the clocks of the
	// hosts the node starts on agree to within the time between two starts,
	// or one more than the last incarnation picked in this program, if the
	// clock has not moved since: a coarse clock, or a testing/synctest
	// bubble, whose clock stands still until every goroutine in it waits.
	Incarnation uint64
	// Resolver maps peer names to addresses.
	Resolver Resolver
	// Registrar, if set, publishes the node on Start and withdraws it on Stop.
	Registrar Registrar
	// Names, if set, is the store of the installation's global names, which
	// Global targets resolve through and Process.Claim claims in. Start
	// watches it before the Registrar; braid.services/etcd keeps it in etcd.
	Names Names
	// Metadata describes this start of the node to the cluster: the
	// application's version, its zone, whatever placement or a rolling
	// deploy decides by. proc reads none of it. It is published with the
	// node's Member through the Registrar, so peers find it in their
	// Membership (Node.Members), and NodeInfo and the Inspector show it. It
	// is fixed for the node's life, so a change is a new start.
	Metadata map[string]string
	// Membership, if set, is watched from Start: a peer that leaves the
	// cluster, or comes back as a newer incarnation, has its links dropped,
	// which fires Down{noconnection} for monitors across them and fails
	// pending calls. An older incarnation reported up is ignored.
	Membership Membership
	// DialOptions are used for every outbound connection: credentials,
	// keepalive, interceptors. Keepalive is what turns a silent partition
	// into a link error; set it here and on the server, whose pings end a
	// silent peer's link to this node, which is what declares it down.
	DialOptions []grpc.DialOption
	// DialOptionsFor, if set, gives more options for the connections to one
	// peer, its link's and Dial's. They come after DialOptions, so they
	// override them: the credentials of another installation, whose nodes
	// present certificates of another CA, say.
	DialOptionsFor func(peer string) []grpc.DialOption
	// Admit runs for every inbound link before it is accepted, with the
	// peer's transport credentials in ctx (grpc/peer) and the identity it
	// claims. An error refuses the link: the peer's dial fails with
	// PermissionDenied. Otherwise the Policy it returns judges everything the
	// peer asks over the link, for as long as the link lasts: messages,
	// calls, monitors and links, exits; a nil Policy lets everything through.
	//
	// It is required, since a peer that is let in may exit any process, and
	// claim any node name: AdmitTLS admits a peer whose verified certificate
	// names its node, and AdmitAll every peer, for a network where whoever
	// reaches the server is trusted.
	Admit func(ctx context.Context, peer NodeID) (Policy, error)
	// Logger defaults to slog.Default().
	Logger *slog.Logger
	// Hooks is the observability tap; nil means none.
	Hooks Hooks
	// CopyLocal clones every locally delivered message, so a sender can keep
	// mutating what it sent. Off by default: the pointer is shared.
	CopyLocal bool
	// DialTimeout bounds a dial: resolving the peer, connecting, and the
	// handshake. A send that waits for a dial waits at most this long, as
	// long as the Resolver and any interceptors in DialOptions honour their
	// ctx. Default 5s.
	DialTimeout time.Duration
	// DialBackoff is the longest a node waits before dialing a peer again
	// once dials to it have failed. Meanwhile everything routed to the peer
	// fails at once with ErrNoConnection rather than wait for a dial that
	// would likely fail too: sends, calls, exits, replies, Downs; a Monitor
	// gets Down{noconnection} at once. The first send after the wait dials
	// again, and the others keep failing while it does. The first wait is a
	// 32nd of DialBackoff, up to a fifth less for jitter. Each further failure
	// doubles it, unless the peer was left alone for longer than DialBackoff,
	// and a dial that succeeds starts over. A link that ends within
	// DialTimeout of coming up counts as a dial that failed, after the wait
	// its dial came after: a path that keeps breaking backs off as one that
	// cannot be dialed does. A link the peer opens lets the
	// next send dial at once, without starting over, since it shows the peer
	// is up but not that this node can reach it. Membership reporting the peer
	// up (not as an older incarnation than this node has seen), or
	// Disconnect, ends the wait. Default 5s; negative dials again at once.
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
type Node struct {
	cfg   Config
	id    NodeID
	log   *slog.Logger
	hooks Hooks

	linkBound bound // Config.MaxQueued and MaxQueuedBytes, for messages and calls

	ctx      context.Context // parent of every process; cancelled first by Stop
	cancel   context.CancelFunc
	dialWG   sync.WaitGroup // finishDial goroutines; Stop waits for them
	releases sync.WaitGroup // each process until its terminate returns, and the releases of its global names (see release); Stop waits for them last

	nextID   atomic.Uint64
	nextRef  atomic.Uint64
	started  atomic.Int64                // unix nanos, 0 before Start succeeds
	startMu  sync.Mutex                  // one Start at a time
	withdraw func(context.Context) error // from Registrar; guarded by mu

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

	// mu guards the fields below, through stopped. A process's lock may be
	// taken inside it (spawn does), never the reverse. Deliveries, and sends
	// over a live link, only read, so they take it shared.
	mu       sync.RWMutex
	procs    map[uint64]*proc
	names    map[string]*proc
	out      map[string]*outLink
	in       map[string]*inLink
	dialing  map[string]*dialOp
	backoff  map[string]*redial // peers whose last dial failed
	dials    map[string]uint64  // per peer, for LinkInfo.Reconnects
	newest   map[string]uint64  // per peer, the newest incarnation seen (see meet)
	epochs   map[string]uint64  // per peer, the sessions with it that ended (see supersede)
	lastIn   map[string]helloNo // per peer, the inbound link that went in last (see serveLink)
	hellos   atomic.Uint64      // numbers the Hellos of inbound links
	members  map[string]Member  // what Membership reports up, by name (see Members)
	watched  chan struct{}      // closed once the Membership's watch ends; nil before Start
	stopping bool               // Stop began: no new processes
	stopped  bool               // links closed: no new links
	// settling counts, per peer, the changes to its links that were decided
	// under mu and are still being carried out: a teardown until the peer is
	// declared down, a new inbound link until it is announced. A new inbound
	// link waits for none to be under way (settled, on mu), so nothing it
	// carries overtakes the old session's Downs, and the peer's inbound link
	// events come in order. (A dial is not held up: its link carries nothing
	// in.)
	settling map[string]int
	// announcing counts, per peer, the sessions with it that began (see
	// linkUp) and are still being announced: the end of one is announced
	// only after it, so a peer's link events come up, down, in that order.
	announcing map[string]int
	settled    *sync.Cond
	wg         sync.WaitGroup // processes

	spawned, exited, deadLetters atomic.Uint64
	subs                         subscribers
}

type pendingCall struct {
	node string
	// ch has room for the one answer. Whoever answers first removes the call
	// from n.pending, under n.pendingMu, so no one else can: takePending,
	// nodeDown, Stop.
	ch chan callResult
}

// takePending removes and returns the call waiting on ref, or nil: the
// caller that gets it answers it.
func (n *Node) takePending(ref uint64) *pendingCall {
	n.pendingMu.Lock()
	defer n.pendingMu.Unlock()
	pc := n.pending[ref]
	delete(n.pending, ref)
	return pc
}

type callResult struct {
	body proto.Message
	err  error
}

// outcome is what a caller gets for an answer with status. A full mailbox
// is answered STATUS_NOPROC with ReasonMailboxFull, which no handler can
// send, and which nodes that know no limit read as ErrNoProc.
func outcome(body proto.Message, status procv1.Status, errText string) callResult {
	switch status {
	case procv1.Status_STATUS_OK:
		return callResult{body: body}
	case procv1.Status_STATUS_NOPROC:
		if errText == ReasonMailboxFull {
			return callResult{err: ErrMailboxFull}
		}
		return callResult{err: ErrNoProc}
	case procv1.Status_STATUS_TYPE:
		return callResult{err: ErrType}
	default:
		return callResult{body: body, err: &RemoteError{Msg: errText}}
	}
}

// NewNode validates cfg and returns a node that is not yet started.
func NewNode(cfg Config) (*Node, error) {
	if cfg.Name == "" || !validName(cfg.Name) {
		return nil, errors.New("proc: Config.Name is required, valid UTF-8 and at most 16 KiB")
	}
	if cfg.Resolver == nil {
		return nil, errors.New("proc: Config.Resolver is required")
	}
	if cfg.Admit == nil {
		return nil, errors.New("proc: Config.Admit is required: AdmitTLS admits peers whose certificates name them, AdmitAll every peer")
	}
	if !validName(cfg.Advertise) {
		return nil, errors.New("proc: Config.Advertise must be valid UTF-8 and at most 16 KiB")
	}
	if !validMetadata(cfg.Metadata) {
		return nil, errors.New("proc: Config.Metadata must be valid UTF-8, each key and value at most 16 KiB")
	}
	if cfg.MaxMessageSize != 0 && cfg.MaxMessageSize < minMessageSize {
		return nil, fmt.Errorf("proc: Config.MaxMessageSize is %d, less than %d", cfg.MaxMessageSize, minMessageSize)
	}
	if cfg.Incarnation == 0 {
		cfg.Incarnation = nextIncarnation()
	}
	cfg.Metadata = maps.Clone(cfg.Metadata)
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

// Name is the node's logical name.
func (n *Node) Name() string { return n.id.Name }

// ID is the node's name and incarnation.
func (n *Node) ID() NodeID { return n.id }

// PID is the node's own pseudo-process (ID 0): the sender of messages sent
// from outside any process.
func (n *Node) PID() PID { return PID{Node: n.id.Name, Incarnation: n.id.Incarnation} }

// Start watches Membership and publishes the node with its Registrar, when
// configured. Processes may be spawned before Start and run immediately;
// Start only makes the node known. ctx bounds it. A call after one that
// succeeded does nothing; after one that failed, Start tries again, once
// the Membership's watch of the failed one has ended; concurrent calls
// wait for the one in progress; after Stop began, Start fails with
// ErrNodeStopped.
func (n *Node) Start(ctx context.Context) error {
	n.startMu.Lock()
	defer n.startMu.Unlock()
	if n.started.Load() != 0 {
		return nil
	}
	n.mu.Lock()
	stopping, previous := n.stopping, n.watched
	n.mu.Unlock()
	if stopping {
		return ErrNodeStopped
	}
	if previous != nil {
		// A Start that failed with its ctx done left its watch to end on the
		// Membership's time: no event of it lands on this one's.
		select {
		case <-previous:
		case <-ctx.Done():
			return fmt.Errorf("proc: start: the last watch has not ended: %w", context.Cause(ctx))
		}
	}
	now := time.Now()
	// A Start that fails undoes itself: it stops watching and waits for the
	// watcher to finish, so that no event from it lands after a retry.
	watching, unwatch := context.WithCancel(n.ctx)
	watched := make(chan struct{})
	failed := func(err error) error {
		unwatch()
		select {
		case <-watched:
		case <-ctx.Done():
		}
		return err
	}
	if m := n.cfg.Membership; m != nil {
		stop := context.AfterFunc(ctx, unlabelled(unwatch)) // ctx bounds the Watch call too
		events, err := m.Watch(watching)
		if !stop() && err == nil {
			err = context.Cause(ctx)
		}
		if err != nil {
			close(watched)
			return failed(fmt.Errorf("proc: membership: %w", err))
		}
		n.mu.Lock()
		stopping = n.stopping
		if !stopping {
			n.watched = watched
		}
		n.mu.Unlock()
		go unlabelled(func() {
			defer close(watched)
			n.watchMembers(events)
		})()
		if stopping {
			// Stop began while this watched: it would not wait for the watch.
			return failed(ErrNodeStopped)
		}
	} else {
		close(watched)
	}
	if names := n.cfg.Names; names != nil {
		stop := context.AfterFunc(ctx, unlabelled(unwatch)) // ctx bounds the Watch call too
		err := names.Watch(watching)
		if !stop() && err == nil {
			err = context.Cause(ctx)
		}
		if err != nil {
			return failed(fmt.Errorf("proc: names: %w", err))
		}
	}
	if r := n.cfg.Registrar; r != nil {
		withdraw, err := r.Register(ctx, Member{Name: n.id.Name, Incarnation: n.id.Incarnation, Addr: n.cfg.Advertise, Metadata: maps.Clone(n.cfg.Metadata)})
		if err != nil {
			return failed(fmt.Errorf("proc: register: %w", err))
		}
		n.mu.Lock()
		stopping := n.stopping
		if !stopping {
			n.withdraw = withdraw
		}
		n.mu.Unlock()
		if stopping {
			// Stop began while this registered: it would not withdraw it.
			return failed(errors.Join(ErrNodeStopped, withdraw(ctx)))
		}
	}
	n.started.Store(now.UnixNano())
	return nil
}

func (n *Node) watchMembers(events <-chan MemberEvent) {
	for ev := range events {
		m, up, changed := n.recordMember(ev)
		if ev.Member.Name != n.id.Name {
			n.memberEvent(ev)
		}
		if changed {
			n.memberChanged(m, up)
		}
	}
}

// recordMember keeps Members up to date: a member reported up replaces one
// of the same name, unless it is an older incarnation than the one kept or
// than the newest this node has seen (fenced, see stale), and one reported
// down goes, if it is the incarnation kept or the event says whichever. A member
// whose name, address or metadata could not be a node's own (NewNode) is
// left out, so that whatever lists Members can send them. It returns the
// member listed or unlisted, if the event changed Members.
func (n *Node) recordMember(ev MemberEvent) (m Member, up, changed bool) {
	m = ev.Member
	listable := m.Name != "" && validName(m.Name) && validName(m.Addr) && validMetadata(m.Metadata)
	if ev.Up && !listable {
		n.log.Warn("left a member out: its name, address or metadata is not valid UTF-8, or is over 16 KiB", "peer", wireText(m.Name))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if ev.Up && m.Incarnation != 0 && m.Incarnation < n.newest[m.Name] {
		return Member{}, false, false // no link with it would go in
	}
	kept, ok := n.members[m.Name]
	switch {
	case ev.Up && !listable:
		// Not listed, but newer than what is kept: that one is gone.
		if ok && (m.Incarnation == 0 || m.Incarnation > kept.Incarnation) {
			delete(n.members, m.Name)
			return kept, false, true
		}
	case ev.Up && (!ok || m.Incarnation == 0 || m.Incarnation >= kept.Incarnation):
		n.members[m.Name] = m
		return m, true, !ok || !sameMember(kept, m) // reported again as it is: no change
	case !ev.Up && ok && (m.Incarnation == 0 || m.Incarnation == kept.Incarnation):
		delete(n.members, m.Name)
		return kept, false, true
	}
	return Member{}, false, false
}

// sameMember says whether two records of a member say the same.
func sameMember(a, b Member) bool {
	return a.Name == b.Name && a.Incarnation == b.Incarnation && a.Addr == b.Addr && maps.Equal(a.Metadata, b.Metadata)
}

// memberChanged announces a change to Members: m listed (up) or unlisted.
func (n *Node) memberChanged(m Member, up bool) {
	kind, hook := EventMemberDown, Hooks.OnMemberDown
	if up {
		kind, hook = EventMemberUp, Hooks.OnMemberUp
	}
	if n.hooks != nil {
		hook(n.hooks, m)
	}
	n.subs.publish(Event{Kind: kind, Member: m})
}

// Members lists the nodes Config.Membership reports up, this one among them
// once it reports it,
// ordered by name, each as the newest incarnation reported and with the
// Metadata it registered: what placement chooses among, by version or zone
// say. It is this node's view, as current as the Membership's events, and
// empty without a Membership. The Metadata maps are shared: do not modify
// them.
func (n *Node) Members() []Member {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return slices.SortedFunc(maps.Values(n.members), func(a, b Member) int { return cmp.Compare(a.Name, b.Name) })
}

// Member returns the member named name, as Members has it.
func (n *Node) Member(name string) (Member, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	m, ok := n.members[name]
	return m, ok
}

// memberEvent drops the links to a peer that left, or that came back as a
// newer incarnation: either way, whatever crossed those links is gone. An
// older incarnation reported up is ignored, as a link from it is refused,
// even once the newest has left: Membership may be wrong that it did.
func (n *Node) memberEvent(ev MemberEvent) {
	peer := NodeID{Name: ev.Member.Name, Incarnation: ev.Member.Incarnation}
	n.mu.Lock()
	var cause error
	restarted := false
	switch newest := n.newest[peer.Name]; {
	case !ev.Up:
		// The links with a peer are with its newest incarnation.
		if newest != 0 && (peer.Incarnation == newest || peer.Incarnation == 0) {
			cause = errors.New("left the cluster")
		}
	case peer.Incarnation == 0: // up, as whichever incarnation it is
		n.forget(peer.Name)
	default:
		var stale error
		if cause, stale = n.meet(peer); stale != nil {
			n.mu.Unlock()
			n.log.Warn("ignored an old incarnation reported up", "peer", peer, "err", stale)
			return
		}
		n.forget(peer.Name) // it is back: dial it at once
		restarted = cause != nil
	}
	// The links judged are the links dropped: taken in the same critical
	// section, not one that may have replaced them since.
	var out *outLink
	var in *inLink
	if cause != nil {
		out, in = n.takeLinks(peer.Name)
	}
	if restarted {
		delete(n.epochs, peer.Name) // a new incarnation counts from 0
	}
	n.mu.Unlock()
	if out != nil || in != nil {
		n.linksLost(out, in, cause)
	}
}

// Stop asks every process to exit (Receive returns ReasonShutdown), waits for
// them until ctx is done, and for the Membership's watch to end, which it
// does once its ctx is, then closes every link. Watchers of this node's
// processes receive Down{shutdown} while the links are still up: every
// outbound link flushes, and is waited on until its peer ends it, or ctx is
// done. A dial in flight completes within Config.DialTimeout and its link is
// discarded; Stop waits for it too, until ctx is done. Then it waits, until
// ctx is done, for the release of the global names its processes held; a
// process that outlives Stop releases its names once it exits, and a claim
// completed after its process exited is released before Claim returns. If
// ctx cuts any of these waits short, Stop returns its error. The Registrar's
// withdraw comes last, and gets a second of its own if ctx is done by then.
func (n *Node) Stop(ctx context.Context) error {
	n.mu.Lock()
	if n.stopping {
		n.mu.Unlock()
		return nil
	}
	n.stopping = true
	n.mu.Unlock()

	n.cancel()
	done := make(chan struct{})
	go unlabelled(func() { n.wg.Wait(); close(done) })()
	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = fmt.Errorf("proc: stop: %w", ctx.Err())
	}
	// The Membership closes its channel once its ctx is done: no member
	// hook or event comes once Stop has returned.
	n.mu.Lock()
	watched := n.watched
	n.mu.Unlock()
	if watched != nil {
		select {
		case <-watched:
		case <-ctx.Done():
			if err == nil {
				err = fmt.Errorf("proc: stop: %w", ctx.Err())
			}
		}
	}

	n.mu.Lock()
	n.stopped = true
	outs, ins := n.out, n.in
	n.out, n.in = map[string]*outLink{}, map[string]*inLink{}
	n.mu.Unlock()
	n.settled.Broadcast() // a dial or a link waiting for a peer's links to settle gives up
	// Let the Down{shutdown} envelopes reach their peers before the links go:
	// every link flushes at once, then each is waited for.
	for _, l := range outs {
		l.shutdown()
	}
	flushed := true
	for _, l := range outs {
		if l.finish(ctx) {
			flushed = false
		}
	}
	if !flushed && err == nil {
		err = fmt.Errorf("proc: stop: %w", ctx.Err())
	}
	for _, l := range ins {
		l.close()
	}
	// A link that came up before the node stopped may still be announced
	// (OnLinkUp): no hook runs once Stop has returned.
	announced := make(chan struct{})
	go unlabelled(func() {
		n.mu.Lock()
		for len(n.announcing) > 0 {
			n.settled.Wait()
		}
		n.mu.Unlock()
		close(announced)
	})()
	select {
	case <-announced:
	case <-ctx.Done():
		if err == nil {
			err = fmt.Errorf("proc: stop: %w", ctx.Err())
		}
	}
	// Calls still waiting on a peer will get no answer, and nothing declares
	// the peers down any more: fail them. They may have been handled.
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
	// A dial that was in flight when the node stopped completes, and
	// finishDial discards its link: wait for it to let go of the node. One
	// that installed its link may still be announcing it, so every dial is
	// waited for, not only those under way.
	dialed := make(chan struct{})
	go unlabelled(func() { n.dialWG.Wait(); close(dialed) })()
	select {
	case <-dialed:
	case <-ctx.Done():
		if err == nil {
			err = fmt.Errorf("proc: stop: %w", ctx.Err())
		}
	}
	// Global names its processes held are given up before the node is
	// withdrawn, which, with etcd, would drop them all at once anyway.
	released := make(chan struct{})
	go unlabelled(func() { n.releases.Wait(); close(released) })()
	select {
	case <-released:
	case <-ctx.Done():
		if err == nil {
			err = fmt.Errorf("proc: stop: %w", ctx.Err())
		}
	}
	n.mu.Lock()
	withdraw := n.withdraw
	n.mu.Unlock()
	if withdraw != nil {
		// Withdrawing is what tells the cluster this node is gone; one peer
		// that never ended its stream must not leave it published.
		wctx, cancel := context.WithCancel(ctx)
		if ctx.Err() != nil {
			wctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		}
		defer cancel()
		if werr := withdraw(wctx); werr != nil {
			err = errors.Join(err, fmt.Errorf("proc: withdraw: %w", werr))
		}
	}
	return err
}

// ---------- registry & inspection ----------

// Whereis resolves a name registered on this node.
func (n *Node) Whereis(name string) (PID, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if p := n.names[name]; p != nil {
		return p.pid, true
	}
	return PID{}, false
}

// Processes snapshots every local process, ordered by PID.
func (n *Node) Processes() []ProcessInfo {
	n.mu.RLock()
	procs := slices.Collect(maps.Values(n.procs))
	n.mu.RUnlock()
	slices.SortFunc(procs, func(a, b *proc) int { return cmp.Compare(a.pid.ID, b.pid.ID) }) // PIDs never change
	out := make([]ProcessInfo, len(procs))
	for i, p := range procs {
		out[i] = p.info()
	}
	return out
}

// Process snapshots one local process.
func (n *Node) Process(pid PID) (ProcessInfo, bool) {
	p := n.local(pid)
	if p == nil {
		return ProcessInfo{}, false
	}
	return p.info(), true
}

// Inspect asks a local process what it currently believes: the map its
// WithInspect function returns, produced on the process's own goroutine
// between two messages. A process busy in a handler answers when it next
// calls Receive; ctx bounds the wait, and the error then wraps ctx.Err(). A
// process that is gone, or exits before answering (its inspect function
// panicked), is ErrNoProc.
func (n *Node) Inspect(ctx context.Context, pid PID) (map[string]string, error) {
	p := n.local(pid)
	if p == nil {
		return nil, ErrNoProc
	}
	return p.inspectNow(ctx)
}

// Query asks a local process q, through the function it was spawned with
// WithQuery, and returns its answer, google.protobuf.Empty for none: ErrNoProc
// itself if it does not run here, ErrNoQuery itself if it answers no queries,
// or the function's error as it returned it.
func (n *Node) Query(ctx context.Context, pid PID, q proto.Message) (answer proto.Message, err error) {
	p := n.local(pid)
	switch {
	case p == nil:
		return nil, ErrNoProc
	case p.query == nil:
		return nil, ErrNoQuery
	}
	defer func() {
		if r := recover(); r != nil {
			answer, err = nil, fmt.Errorf("proc: query %s panicked: %v", pid, r)
		}
	}()
	answer, err = p.query(ctx, q)
	if answer == nil && err == nil {
		answer = &emptypb.Empty{}
	}
	return answer, err
}

// SetLogLevel sets the threshold of a local process's Log() at runtime.
func (n *Node) SetLogLevel(pid PID, level slog.Level) error {
	p := n.local(pid)
	if p == nil {
		return ErrNoProc
	}
	p.level.Store(int64(level))
	p.levelSet.Store(true)
	return nil
}

// Info snapshots the node.
func (n *Node) Info() NodeInfo {
	n.mu.Lock()
	info := NodeInfo{
		ID:          n.id,
		Advertise:   n.cfg.Advertise,
		Metadata:    maps.Clone(n.cfg.Metadata),
		Processes:   len(n.procs),
		Spawned:     n.spawned.Load(),
		Exited:      n.exited.Load(),
		DeadLetters: n.deadLetters.Load(),
	}
	if s := n.started.Load(); s != 0 {
		info.StartedAt = time.Unix(0, s)
	}
	for _, l := range n.out {
		li := l.info()
		li.Sessions = n.epochs[l.peer.Name]
		info.Links = append(info.Links, li)
	}
	for peer := range n.backoff {
		if r := n.backedOff(peer); r != nil {
			info.Links = append(info.Links, LinkInfo{
				Peer: NodeID{Name: peer}, Outbound: true, State: LinkDown,
				Reconnects: n.dials[peer], LastError: r.why, RetryAt: r.at, Sessions: n.epochs[peer],
			})
		}
	}
	for _, l := range n.in {
		li := l.info()
		li.Sessions = n.epochs[l.peer.Name]
		info.Links = append(info.Links, li)
	}
	n.mu.Unlock()
	// Outbound links were collected first, so a stable sort by peer keeps
	// each peer's outbound link ahead of its inbound one.
	slices.SortStableFunc(info.Links, func(a, b LinkInfo) int { return cmp.Compare(a.Peer.Name, b.Peer.Name) })
	return info
}

var (
	// errDisconnected is why Disconnect dropped a link, or a dial.
	errDisconnected = errors.New("disconnected")
	// errSessionEnded is why a dial's link was dropped: this node ended its
	// session with the peer while it dialed (see finishDial).
	errSessionEnded = errors.New("the session it was dialed in ended")
	// errUnread is why a session ended when a link from the peer came after
	// its next one, and was not read (see serveLink).
	errUnread = errors.New("a link from it came after its next one, unread")
)

// Disconnect drops every link with peer, and a dial to it under way, as if
// the network had, and forgets that dials to it failed (Config.DialBackoff).
// It keeps the newest incarnation of peer this node has seen, so an older
// one stays refused (see Config.Incarnation). Monitors across it fire
// Down{noconnection} and pending calls fail, as do sends waiting for the
// dial; the next send dials again. It reports whether there was a link to
// drop.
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

// Peers lists nodes with a live link in either direction.
func (n *Node) Peers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	seen := make(map[string]struct{}, len(n.out)+len(n.in))
	for p := range n.out {
		seen[p] = struct{}{}
	}
	for p := range n.in {
		seen[p] = struct{}{}
	}
	return slices.Sorted(maps.Keys(seen))
}

// Dial opens a connection to peer's gRPC server as the node reaches it,
// through Config.Resolver and with Config.DialOptions and DialOptionsFor,
// credentials and all:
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

// dialOptions are the options for connections to peer: Config.DialOptions,
// then whatever DialOptionsFor adds, which therefore wins.
func (n *Node) dialOptions(peer string) []grpc.DialOption {
	if n.cfg.DialOptionsFor == nil {
		return n.cfg.DialOptions
	}
	return append(slices.Clip(n.cfg.DialOptions), n.cfg.DialOptionsFor(peer)...)
}

// Membership returns Config.Membership, or nil: for a component that follows
// the cluster as the node does, braid.services/leader say.
func (n *Node) Membership() Membership { return n.cfg.Membership }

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

// SendTo delivers m from the node to an untyped target: a PID, a Name, or an
// Addr of another type, as Addr.Send does to a typed one. The target's type
// is checked on delivery only.
func (n *Node) SendTo(ctx context.Context, to Target, m proto.Message) error {
	return n.send(ctx, n.PID(), nil, destOf(to), m, MetadataFrom(ctx))
}

// CallTo calls an untyped target from the node, as Addr.Call does a typed
// one, and types the reply as R.
func (n *Node) CallTo[R proto.Message](ctx context.Context, to Target, req proto.Message) (R, error) {
	return typed[R](n.doCall(ctx, n.PID(), nil, destOf(to), req, MetadataFrom(ctx), 0, nil))
}

// Exit asks a process anywhere to terminate with reason. As for SendTo, ctx
// bounds only the wait for a connection to a peer this node has no link to
// yet.
func (n *Node) Exit(ctx context.Context, to Target, reason string) error {
	return n.exit(ctx, n.PID(), to, reason)
}

// Wait waits until a process of this node exits, or ctx is done, and
// returns its exit reason: what a program that runs its services under one
// supervisor needs to stop when it gives up, and, after Exit, to know it
// is down. The target is a PID, a Name or a global name; one that no
// process of this node holds, or that has exited, is ErrNoProc, so after
// Exit it says the process is gone already. A process of a peer is an
// error: Wait is a watch placed without a process, which only a process of
// this node can carry.
func (n *Node) Wait(ctx context.Context, to Target) (string, error) {
	to, _ = n.resolveTarget(to)
	pid, name := to.target()
	if pid.Node != n.id.Name && pid.Node != "" {
		return "", fmt.Errorf("proc: %v is a process of %s: Wait is for a process of this node", to, pid.Node)
	}
	p := n.lookup(pid, name)
	if p == nil {
		return "", ErrNoProc
	}
	ref := Ref{Node: n.id.Name, ID: n.nextRef.Add(1)}
	ch := make(chan string, 1)
	n.waitersMu.Lock()
	n.waiters[ref.ID] = ch
	n.waitersMu.Unlock()
	forget := func() {
		n.waitersMu.Lock()
		delete(n.waiters, ref.ID)
		n.waitersMu.Unlock()
	}
	if !p.addWatcher(ref, watcher{pid: n.PID()}) {
		forget()
		return "", ErrNoProc
	}
	select {
	case reason := <-ch:
		return reason, nil
	case <-ctx.Done():
		p.removeWatcher(ref)
		forget()
		return "", ctx.Err()
	}
}

// ---------- the operations; each has a local and a remote path ----------

// hookSend runs OnSend. md is final: a process's inherited metadata was
// merged in by the method that sent (see proc.outgoing).
func (n *Node) hookSend(from PID, sender *proc, pid PID, name string, body proto.Message, md Metadata, call bool) (Metadata, Done) {
	if n.hooks == nil {
		return md, nil
	}
	s := SendInfo{From: from, To: pid, ToName: name, Body: body, Call: call, Remote: pid.Node != n.id.Name}
	if sender != nil {
		s.FromLabel = sender.label
	}
	return n.hooks.OnSend(s, md)
}

func (n *Node) send(ctx context.Context, from PID, sender *proc, to dest, body proto.Message, md Metadata) (err error) {
	to = n.resolveDest(to)
	pid, name := to.pid, to.name
	md, done := n.hookSend(from, sender, pid, name, body, md, false)
	if done != nil {
		defer func() { done(err) }()
	}
	if sender != nil {
		sender.sent.Add(1)
	}
	if pid.Node == n.id.Name {
		if n.cfg.CopyLocal {
			body = proto.Clone(body)
		}
		n.deliver(pid, name, item{from: from, body: body, md: md}, nil)
		return nil
	}
	env := wire(procv1.Kind_KIND_SEND, from, pid, name)
	env.Metadata = md
	if err := n.encode(env, body); err != nil {
		return err
	}
	return n.route(ctx, pid.Node, env)
}

// doCall calls to and waits for the answer. watch, unless 0, is the ref the
// call goes by, and asks the callee to place its caller's watch under (see
// WatchedBy); await then records the watch, and reports false if the caller
// has exited: it runs once the call's way is known, just before it leaves.
func (n *Node) doCall(ctx context.Context, from PID, caller *proc, to dest, req proto.Message, md Metadata, watch uint64, await func() bool) (r callResult) {
	to = n.resolveDest(to)
	pid, name := to.pid, to.name
	md, done := n.hookSend(from, caller, pid, name, req, md, true)
	if done != nil {
		defer func() { done(r.err) }()
	}
	if err := ctx.Err(); err != nil {
		return callResult{err: err} // sends nothing: a ctx error from a call is otherwise ambiguous
	}
	if caller != nil {
		caller.sent.Add(1)
		caller.callsInFlight.Add(1)
		caller.setState(StateWaitingReply)
		defer func() { caller.callsInFlight.Add(-1); caller.setState(StateRunning) }()
	}
	if pid.Node == n.id.Name {
		if await != nil && !await() {
			return callResult{err: ErrNoProc}
		}
		return n.callLocal(ctx, from, pid, name, req, md, watch)
	}
	return n.callRemote(ctx, from, pid, name, req, md, watch, await)
}

// callRef is the ref a call goes by: watch, the ref of the watch it asks for,
// or a new one.
func (n *Node) callRef(watch uint64) uint64 {
	if watch != 0 {
		return watch
	}
	return n.nextRef.Add(1)
}

// callLocal calls a process of this node. Its caller waits on a channel of
// its own, which the call leaves in the process's open calls when it is
// queued, and whoever takes it from there answers it: the process's Reply,
// its exit, or Stop, if the process outlives it. deliver answers a call it
// cannot queue. No one else can, so nothing needs to find the call by its
// ref, and the caller waits on nothing else but its ctx.
func (n *Node) callLocal(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata, watch uint64) callResult {
	if n.cfg.CopyLocal {
		req = proto.Clone(req)
	}
	ch := make(chan callResult, 1)
	it := item{from: from, body: req, md: md, ref: n.callRef(watch), watch: watch != 0}
	if d, ok := ctx.Deadline(); ok {
		it.deadline = unixNanos(d)
	}
	n.deliver(to, name, it, ch)
	select {
	case r := <-ch:
		return r
	case <-ctx.Done():
		return callResult{err: ctx.Err()}
	}
}

// callRemote calls a process of a peer, which answers by ref: the call
// waits in n.pending. It goes there, and its watch is recorded (await), only
// once the link it goes on is known: a session with the peer that ends while
// it waits for a dial is not one it went on, so its end does not fail it.
func (n *Node) callRemote(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata, watch uint64, await func() bool) callResult {
	ref := n.callRef(watch)
	env := wire(procv1.Kind_KIND_CALL, from, to, name)
	env.Ref, env.Metadata, env.Watch = ref, md, watch != 0
	if err := n.encode(env, req); err != nil {
		return callResult{err: err}
	}
	l, err := n.getOut(ctx, to.Node)
	if err != nil {
		return callResult{err: err}
	}
	if d, ok := ctx.Deadline(); ok {
		// Time left once the link is there, rather than the deadline, so
		// that the peer's clock need not agree with this one's; at least
		// 1ns, which still says "a deadline", for one that has just passed.
		env.TimeoutNanos = max(int64(time.Until(d)), 1)
	}
	if await != nil && !await() {
		return callResult{err: ErrNoProc}
	}
	pc := &pendingCall{node: to.Node, ch: make(chan callResult, 1)}
	n.pendingMu.Lock()
	n.pending[ref] = pc
	n.pendingMu.Unlock()
	// Whatever answers the call removes it from pending first (see
	// pendingCall), so only a call that ends unanswered does it here, and
	// takes pendingMu again: a route error, ctx, or a panic on the way.
	answered := false
	defer func() {
		if !answered {
			n.pendingMu.Lock()
			delete(n.pending, ref)
			n.pendingMu.Unlock()
		}
	}()
	if err := l.send(env); err != nil {
		return callResult{err: err}
	}
	select {
	case r := <-pc.ch:
		answered = true
		return r
	case <-ctx.Done():
		return callResult{err: ctx.Err()}
	}
}

// reply answers a call: a caller of this node on a.ch, the channel it waits
// on, one of a peer's by ref. Only an answer that is not an error brings the
// watch placed for the caller, a.watched; another takes it back. dispatching
// is set when the answer comes from dispatch, on the link the call arrived by;
// see routeOrCut.
func (n *Node) reply(from, to PID, ref uint64, a answerTo, body proto.Message, status procv1.Status, errText string, dispatching bool) error {
	remote := to.Node != n.id.Name
	var env *procv1.Envelope
	var failed error
	if remote {
		// An answer that cannot be carried, one that does not encode or is
		// too large, is answered as that error: its caller must not wait
		// for ever, and the link must not carry what its peer would refuse.
		if env, failed = n.replyEnv(from, to, ref, body, status, errText); failed != nil {
			status, errText = procv1.Status_STATUS_ERROR, failed.Error()
			if errors.Is(failed, ErrTooLarge) {
				errText = ErrTooLarge.Error() // what the caller's errors.Is matches
			}
			env, _ = n.replyEnv(from, to, ref, nil, status, errText)
		}
	}
	if status != procv1.Status_STATUS_OK {
		n.unwatch(openCall{to, ref}, a.watched)
		a.watched = PID{}
	}
	if !remote {
		// With no ch, the call was answered already: this is a second Reply,
		// or one after the process's exit, or Stop, answered for it.
		if a.ch != nil {
			n.noteWatched(to, ref, a.watched)
			answer(a.ch, outcome(body, status, errText))
		}
		return nil
	}
	env.WatchedId = a.watched.ID
	return cmp.Or(n.routeOrCut(to.Node, env, a.via, dispatching), failed)
}

// replyEnv is the envelope of a reply to a caller of a peer, and why it
// cannot be sent as it is, if it cannot.
func (n *Node) replyEnv(from, to PID, ref uint64, body proto.Message, status procv1.Status, errText string) (*procv1.Envelope, error) {
	env := wire(procv1.Kind_KIND_REPLY, from, to, "")
	env.Ref, env.Status, env.Reason = ref, status, wireText(errText)
	if body == nil {
		return env, nil // its reason is cut to maxText, well within any MaxMessageSize
	}
	return env, n.encode(env, body)
}

// routeOrCut routes a reply or a Down. The peer waits for those over a link
// of its own, which stays up when this node cannot reach it back, so it would
// never learn that one was lost. When one cannot be routed, that link goes
// too, told why: the peer sees this node as unreachable, its calls fail and
// its monitors fire, as if the connection had broken both ways. That link is
// via, the one the call or the watch came by: one that has replaced it since
// belongs to a session owed nothing, and a closed one takes no cut. A nil via
// (a request of this node's, or one already answered) cuts nothing.
//
// An answer dispatch makes itself (no such process, wrong type) runs on via,
// holding it: closing that link, as Stop and Disconnect do, waits for the
// frame. It must not wait for a dial there. With no link to the peer yet, it
// is queued on the dial, which writes it first, in order with the other
// answers, once the link is up.
func (n *Node) routeOrCut(node string, env *procv1.Envelope, via *inLink, dispatching bool) error {
	var err error
	if dispatching {
		n.mu.Lock()
		l := n.out[node]
		if l == nil && !n.stopped {
			var d *dialOp
			if d, err = n.dialFor(node); err == nil {
				d.answers = append(d.answers, env)
				if via != nil && !slices.Contains(d.cut, via) {
					d.cut = append(d.cut, via)
				}
				n.mu.Unlock()
				return nil
			}
		}
		n.mu.Unlock()
		if l != nil {
			err = l.send(env)
		}
	} else {
		err = n.route(context.Background(), node, env)
	}
	if le, ok := errors.AsType[*LinkError](err); ok && via != nil {
		via.abort(le.Err)
	}
	return err
}

// noteWatched tells caller, a process of this node, that the answer to its
// call ref names watched, if it does, before the answer reaches it (see
// proc.settleWatch).
func (n *Node) noteWatched(caller PID, ref uint64, watched PID) {
	if watched.IsZero() {
		return
	}
	if p := n.lookup(caller, ""); p != nil {
		p.noteWatched(Ref{Node: n.id.Name, ID: ref}, watched)
	}
}

// unwatch takes back the watch placed on watched, if any, for the caller of
// the call c, whose answer will not bring it.
func (n *Node) unwatch(c openCall, watched PID) {
	if w := n.local(watched); w != nil {
		w.removeWatcher(Ref{Node: c.from.Node, ID: c.ref})
	}
}

// monitor places from's watch of to under ref: on a process of this node at
// once, with l nil, and on one of a peer over l, the link to it.
func (n *Node) monitor(from PID, to Target, ref uint64, l *outLink) error {
	pid, name := to.target()
	if l == nil {
		n.deliverMonitor(from, pid, name, ref, nil)
		return nil
	}
	env := wire(procv1.Kind_KIND_MONITOR, from, pid, name)
	env.Ref = ref
	return l.send(env)
}

func (n *Node) demonitor(from PID, to Target, ref uint64) error {
	pid, name := to.target()
	if pid.Node == n.id.Name {
		n.deliverDemonitor(from, pid, name, ref)
		return nil
	}
	env := wire(procv1.Kind_KIND_DEMONITOR, from, pid, name)
	env.Ref = ref
	return n.route(context.Background(), pid.Node, env)
}

// down tells a watcher that what it monitors is gone. via is the inbound
// link its watch came by, and dispatching is as for reply.
func (n *Node) down(from, to PID, ref uint64, reason string, via *inLink, dispatching bool) error {
	if to.Node == n.id.Name {
		n.deliverDown(from, to, ref, reason)
		return nil
	}
	env := wire(procv1.Kind_KIND_DOWN, from, to, "")
	env.Ref, env.Reason = ref, wireText(reason)
	return n.routeOrCut(to.Node, env, via, dispatching)
}

func (n *Node) exit(ctx context.Context, from PID, to Target, reason string) error {
	to, _ = n.resolveTarget(to)
	pid, name := to.target()
	if pid.Node == n.id.Name {
		n.deliverExit(pid, name, reason)
		return nil
	}
	env := wire(procv1.Kind_KIND_EXIT, from, pid, name)
	env.Reason = wireText(reason)
	return n.route(ctx, pid.Node, env)
}

// route queues env on the link to node, dialing it if needed. ctx bounds the
// wait for the dial. Sends through an address, the node's SendTo and Exit,
// and calls pass their caller's ctx; everything else passes
// context.Background(): replies, monitors, Downs, a process's SendTo and
// Exit, and timers wait for the dial, which Config.DialTimeout bounds.
// While dials to node are backed off, route fails at once.
func (n *Node) route(ctx context.Context, node string, env *procv1.Envelope) error {
	l, err := n.getOut(ctx, node)
	if err != nil {
		return err
	}
	return l.send(env)
}

// ---------- local delivery; also the sink for decoded inbound envelopes ----------

// deliver queues a message, or a call (it.ref set), for a process of this
// node, or answers for it if there is none that takes it. reply is what a
// caller of this node waits on (see callLocal).
func (n *Node) deliver(to PID, name string, it item, reply chan<- callResult) {
	p := n.lookup(to, name)
	if p == nil {
		n.deadLetter(it.from, to, it.body, ReasonNoProc)
		if it.ref != 0 {
			_ = n.reply(to, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_NOPROC, "", true)
		}
		return
	}
	if !p.accept(it.body) {
		n.deadLetter(it.from, p.pid, it.body, ReasonType)
		if it.ref != 0 {
			_ = n.reply(p.pid, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_TYPE, "", true)
		}
		return
	}
	if n.hooks != nil {
		it.at = time.Now().UnixNano() // for OnReceive's exact wait
	}
	var queued, full bool
	if it.ref == 0 {
		queued, full = p.offer(it)
	} else {
		queued, full = p.queueCall(it, reply)
	}
	switch {
	case queued:
	case full:
		n.deadLetter(it.from, p.pid, it.body, ReasonMailboxFull)
		if it.ref != 0 {
			_ = n.reply(p.pid, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_NOPROC, ReasonMailboxFull, true)
		}
	default:
		n.deadLetter(it.from, p.pid, it.body, ReasonNoProc)
		if it.ref != 0 {
			_ = n.reply(p.pid, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_NOPROC, "", true)
		}
	}
}

// answer answers a call of this node's on the channel its caller waits on.
// Only the call's one holder answers it (see callLocal), so the send never
// finds the channel full; were it to, a blocked send would hang an exit or
// a Stop.
func answer(ch chan<- callResult, r callResult) {
	select {
	case ch <- r:
	default:
	}
}

// deliverReply answers a call this node made to a peer.
func (n *Node) deliverReply(ref uint64, body proto.Message, status procv1.Status, errText string) {
	if pc := n.takePending(ref); pc != nil { // or the caller gave up
		pc.ch <- outcome(body, status, errText)
	}
}

// deliverMonitor places a monitor, or a link, of from on a process of this
// node; via is the inbound link it came by, nil for one of this node.
func (n *Node) deliverMonitor(from, to PID, name string, ref uint64, via *inLink) {
	r := Ref{Node: from.Node, ID: ref}
	p := n.lookup(to, name)
	if p == nil || !p.addWatcher(r, watcher{pid: from, via: via}) {
		_ = n.down(to, from, ref, ReasonNoProc, via, true)
	}
}

func (n *Node) deliverDemonitor(from, to PID, name string, ref uint64) {
	if p := n.lookup(to, name); p != nil {
		p.removeWatcher(Ref{Node: from.Node, ID: ref})
	}
}

func (n *Node) deliverDown(from, to PID, ref uint64, reason string) {
	if to.ID == 0 && from.Node == n.id.Name { // the node's own, from a process of it: a Wait
		n.waitersMu.Lock()
		ch := n.waiters[ref]
		delete(n.waiters, ref)
		n.waitersMu.Unlock()
		if ch != nil {
			ch <- reason // its one place, kept for this
		}
		return
	}
	p := n.lookup(to, "")
	if p == nil {
		return
	}
	r := Ref{Node: n.id.Name, ID: ref}
	switch t, link, ok := p.dropWatch(r, reason); {
	case !ok: // demonitored or unlinked meanwhile
	case link:
		p.exitSignal(from, cmp.Or(t.name, t.global), reason)
	default:
		p.push(item{from: from, down: &Down{Ref: r, PID: from, Name: cmp.Or(t.name, t.global), Reason: reason}})
	}
}

func (n *Node) deliverExit(to PID, name, reason string) {
	if p := n.lookup(to, name); p != nil {
		p.cancel(&ExitError{Reason: reason})
	}
}

func (n *Node) deadLetter(from, to PID, body proto.Message, reason string) {
	n.deadLetters.Add(1)
	if n.hooks != nil {
		n.hooks.OnDeadLetter(from, to, body, reason)
	}
	if n.subs.active() {
		n.subs.publish(Event{Kind: EventDeadLetter, From: from, To: to, Type: typeName(body), Reason: reason})
	}
	n.log.Debug("dead letter", "from", from, "to", to, "reason", reason, "type", typeName(body))
}

// dispatch handles an envelope that arrived on via, the inbound link from
// peer: its sender is a process of peer, its target one of this node. pol,
// the link's Policy, judges what the peer asks; what it refuses is answered
// as for a process that does not exist. An answer that cannot go back cuts
// via (see routeOrCut).
func (n *Node) dispatch(via *inLink, peer string, pol Policy, env *procv1.Envelope) {
	from := PID{Node: peer, Incarnation: env.GetFromIncarnation(), ID: env.GetFromId()}
	to := PID{Node: n.id.Name, Incarnation: env.GetToIncarnation(), ID: env.GetToId()}
	name, ref := env.GetToName(), env.GetRef()
	if op := opOf(env.GetKind()); pol != nil && op != 0 && !n.admits(pol, op, to, name) {
		n.deadLetter(from, to, nil, ReasonDenied)
		switch op {
		case OpCall:
			_ = n.reply(to, from, ref, answerTo{via: via}, nil, procv1.Status_STATUS_NOPROC, "", true)
		case OpMonitor:
			_ = n.down(to, from, ref, ReasonNoProc, via, true)
		}
		return
	}
	switch env.GetKind() {
	case procv1.Kind_KIND_SEND:
		body, err := decodeBody(env)
		if err != nil {
			n.log.Warn("undecodable message", "err", err)
			n.deadLetter(from, to, nil, ReasonType)
			return
		}
		n.deliver(to, name, item{from: from, body: body, md: env.GetMetadata()}, nil)
	case procv1.Kind_KIND_CALL:
		body, err := decodeBody(env)
		if err != nil {
			n.log.Warn("undecodable call", "err", err)
			_ = n.reply(to, from, ref, answerTo{via: via}, nil, procv1.Status_STATUS_TYPE, "", true)
			return
		}
		it := item{from: from, body: body, md: env.GetMetadata(), ref: ref, watch: env.GetWatch(), via: via}
		if t := env.GetTimeoutNanos(); t > 0 {
			it.deadline = unixNanos(time.Now().Add(time.Duration(t)))
		}
		n.deliver(to, name, it, nil)
	case procv1.Kind_KIND_REPLY:
		if to.Incarnation != n.id.Incarnation {
			// A reply to a call of an earlier incarnation of this node,
			// whose refs this one reuses: its caller is gone.
			return
		}
		if id := env.GetWatchedId(); id != 0 {
			n.noteWatched(to, ref, PID{Node: peer, Incarnation: env.GetFromIncarnation(), ID: id})
		}
		var body proto.Message
		if env.GetBodyType() != "" {
			var err error
			if body, err = decodeBody(env); err != nil {
				n.deliverReply(ref, nil, procv1.Status_STATUS_TYPE, "")
				return
			}
		}
		n.deliverReply(ref, body, env.GetStatus(), env.GetReason())
	case procv1.Kind_KIND_MONITOR:
		n.deliverMonitor(from, to, name, ref, via)
	case procv1.Kind_KIND_DEMONITOR:
		n.deliverDemonitor(from, to, name, ref)
	case procv1.Kind_KIND_DOWN:
		n.deliverDown(from, to, ref, env.GetReason())
	case procv1.Kind_KIND_EXIT:
		n.deliverExit(to, name, env.GetReason())
	}
}

// nodeDown fails everything that depended on peer: pending calls get
// ErrNoConnection, monitors of its processes fire Down{noconnection}, links
// to them exit their processes with noconnection, and monitors and links its
// processes held on ours are dropped.
func (n *Node) nodeDown(peer string, err error) {
	n.mu.RLock()
	procs := slices.Collect(maps.Values(n.procs))
	n.mu.RUnlock()
	var failed []*pendingCall
	n.pendingMu.Lock()
	for ref, pc := range n.pending {
		if pc.node == peer {
			delete(n.pending, ref)
			failed = append(failed, pc)
		}
	}
	n.pendingMu.Unlock()
	// The cause travels with the error (a transport error, "left the
	// cluster"); LinkError matches ErrNoConnection either way.
	cause := err
	if cause == nil {
		cause = ErrNoConnection
	}
	for _, pc := range failed {
		pc.ch <- callResult{err: &LinkError{Peer: peer, Err: cause}}
	}
	for _, p := range procs {
		downs, exits := p.peerDown(peer)
		for _, d := range downs {
			p.push(item{from: d.PID, down: &d})
		}
		for _, e := range exits {
			p.exitSignal(e.PID, e.Name, e.Reason)
		}
	}
	n.log.Debug("node down", "peer", peer, "err", err)
}

// ---------- wire helpers ----------

// wire starts an envelope from a process of this node to one of the node it
// is sent to; the node names are the link's, not the envelope's.
// unixNanos is a deadline in unix nanoseconds, held to what an int64 can
// say: one past the year 2262 becomes the latest, which is as good as none
// and, unlike an overflow, still in the future.
func unixNanos(t time.Time) int64 {
	if t.After(latest) {
		return math.MaxInt64
	}
	return t.UnixNano()
}

var latest = time.Unix(0, math.MaxInt64)

func wire(kind procv1.Kind, from, to PID, name string) *procv1.Envelope {
	return &procv1.Envelope{
		Kind:            kind,
		FromIncarnation: from.Incarnation, FromId: from.ID,
		ToIncarnation: to.Incarnation, ToId: to.ID, ToName: wireName(name),
	}
}

// validName reports whether a process name can travel to a peer: valid
// UTF-8, which protobuf needs of a string, and at most maxText bytes.
// WithName refuses any other.
func validName(name string) bool { return len(name) <= maxText && utf8.ValidString(name) }

// validMetadata reports whether each key and value of md is a valid name.
func validMetadata(md map[string]string) bool {
	for k, v := range md {
		if !validName(k) || !validName(v) {
			return false
		}
	}
	return true
}

// wireName is name as a peer is sent it: as it is, or, for one that cannot
// travel and so no process holds, "", which with no PID is no process, so
// the peer answers as for one that does not exist.
func wireName(name string) string {
	if !validName(name) {
		return ""
	}
	return name
}

// wireText is an exit reason or an error's text as a peer is sent it: valid
// UTF-8, and at most about maxText bytes, so that no answer outgrows a frame
// for it.
func wireText(s string) string {
	if len(s) > maxText {
		s = s[:maxText]
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

// encode puts m in env, a message or a call to a peer, or a reply, and
// checks that the peer can be sent it (see fits).
func (n *Node) encode(env *procv1.Envelope, m proto.Message) error {
	if err := encodeBody(env, m); err != nil {
		return err
	}
	for k, v := range env.GetMetadata() {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return fmt.Errorf("proc: encode: metadata %q is not valid UTF-8", k)
		}
	}
	return n.fits(env)
}

// fits fails an envelope larger than a peer's server takes, which would end
// the link it went on.
func (n *Node) fits(env *procv1.Envelope) error {
	if size, limit := proto.Size(env), n.cfg.MaxMessageSize-frameOverhead; size > limit {
		return fmt.Errorf("%w: %d bytes encoded, Config.MaxMessageSize allows %d", ErrTooLarge, size, limit)
	}
	return nil
}

func encodeBody(env *procv1.Envelope, m proto.Message) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return fmt.Errorf("proc: encode: %w", err)
	}
	env.BodyType, env.Body = typeName(m), b
	return nil
}

func decodeBody(env *procv1.Envelope) (proto.Message, error) {
	if env.GetBodyType() == "" {
		return nil, errors.New("proc: empty body")
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(env.GetBodyType()))
	if err != nil {
		return nil, err
	}
	m := mt.New().Interface()
	if err := proto.Unmarshal(env.GetBody(), m); err != nil {
		return nil, err
	}
	return m, nil
}

func typeName(m proto.Message) string {
	if m == nil {
		return ""
	}
	return string(m.ProtoReflect().Descriptor().FullName())
}
