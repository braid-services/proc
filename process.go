package proc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// proc is the untyped half of a process; Process[M] is a typed view of it.
type proc struct {
	n       *Node
	pid     PID
	name    string // WithName; fixed at spawn
	label   string
	typ     string
	parent  PID
	mbox    *mailbox
	limit   int64 // WithMailboxLimit; 0 is none
	inspect func() map[string]string
	accept  func(proto.Message) bool

	// current is the metadata of the message being handled, after
	// OnReceive: what the process's own sends inherit. handling ends what
	// OnReceive started. Both are touched only by the process's goroutine,
	// but current is read by sends that user code may make from others.
	current  atomic.Pointer[Metadata]
	handling Done
	ctx      context.Context
	cancel   context.CancelCauseFunc
	started  time.Time
	log      *slog.Logger

	sent     atomic.Uint64
	exiting  atomic.Bool // its function has returned
	lastMsg  atomic.Pointer[string]
	trapExit atomic.Bool

	// busy is the time not spent waiting in receive, by sinceStart: while
	// waiting, -1 less the total; otherwise when the current stretch began
	// less the total before it.
	busy      atomic.Int64
	busySince atomic.Int64 // by sinceStart: the last wait's end or batch taken
	waits     int          // receives waiting, one inside another's inspect; the process's goroutine only
	// waited is how long the batch the process takes from had waited when
	// it took its first item (OnReceive's Waited). The process's goroutine
	// only.
	waited time.Duration

	// mu guards what follows. Taken inside Node.mu, never around it, and
	// never while another process's is held.
	mu       sync.Mutex
	exited   bool
	watchers map[Ref]watcher       // who monitors me, or is linked to me
	monitors map[Ref]monitorTarget // whom I monitor
	downs    map[Ref]struct{}      // monitors whose Down is due and not yet taken (I37)
	links    map[Ref]monitorTarget // whom I am linked to: one per target
	open     map[openCall]answerTo // calls queued or taken, not yet answered
	calls    madeCalls             // calls it waits on
	asks     []*inspectReq         // Inspects waiting to be served, oldest first
	asked    atomic.Int32          // len(asks), which receive reads without mu
	exit     atomic.Uint32         // an exitState
}

// exitState is how far a process is in hearing that its ctx ends (I48).
type exitState = uint32

const (
	exitNone     exitState = iota
	exitDue                // set before the ctx ends: Receive has yet to report it
	exitReported           // Receive may take mail again
)

// SpawnOption configures Node.Spawn, Process.Spawn and Process.SpawnMonitor.
type SpawnOption func(*spawnOpts)

type spawnOpts struct {
	name                  string
	label                 string
	inspect               func() map[string]string
	linkParent, linkChild bool
	monitor               bool // the parent monitors the child from before it runs (SpawnMonitor)
	mailboxLimit          int
}

// WithName registers the process under name on its node before it runs.
// The name is held until the process exits; while another process holds it,
// spawning fails with ErrNameTaken. A name must be valid UTF-8 and at most
// 16 KiB, so that peers can address it, or the spawn fails. An empty name
// registers nothing, as no WithName does, and of several the last applies:
// a WithName after options a caller passed decides the name.
func WithName(name string) SpawnOption { return func(o *spawnOpts) { o.name = name } }

// WithLabel tags the process with a low-cardinality label, the key metrics
// aggregate by. Defaults to the type of M.
func WithLabel(label string) SpawnOption { return func(o *spawnOpts) { o.label = label } }

// WithInspect lets the process publish what it currently believes. fn runs
// on the process's own goroutine, inside Receive, so it may read the
// process's state without locking, and return a map the process goes on
// changing: Inspect returns a copy. A panic in fn is the process's own: it
// exits with reason "panic: …", and Inspect returns ErrNoProc. See
// Node.Inspect.
func WithInspect(fn func() map[string]string) SpawnOption {
	return func(o *spawnOpts) { o.inspect = fn }
}

// WithMailboxLimit bounds the process's mailbox: while it holds n items, a
// message sent to the process is a dead letter with reason ReasonMailboxFull,
// and a call to it fails with ErrMailboxFull, never handled, so making it
// again cannot run it twice. Both hold whether the sender runs on this node
// or another: Send's error still means only that the message could not leave,
// so a sender that must know calls. Downs and Exiteds always get in, and
// count. Zero, the default, is no bound; a negative n makes the spawn fail.
func WithMailboxLimit(n int) SpawnOption { return func(o *spawnOpts) { o.mailboxLimit = n } }

// LinkParent links the child to the process that spawns it, before the child
// runs: when the parent exits, the child does too, with the parent's reason,
// or receives an Exited if it traps exits. See Process.Link. It is for
// Process.Spawn and SpawnMonitor: Node.Spawn, which has no parent, refuses it.
func LinkParent() SpawnOption { return func(o *spawnOpts) { o.linkParent = true } }

// LinkChild links the spawning process to the child, before the child runs:
// when the child exits, the parent does too, with the child's reason, or
// receives an Exited if it traps exits. A parent that needs what the child
// sends it last traps exits, or uses SpawnMonitor instead (see Process.Link).
// With LinkParent as well, the two are linked both ways, as Erlang's
// spawn_link does. Node.Spawn refuses it.
func LinkChild() SpawnOption { return func(o *spawnOpts) { o.linkChild = true } }

var (
	errNoParent     = errors.New("proc: LinkParent and LinkChild need a parent: spawn with Process.Spawn")
	errMailboxLimit = errors.New("proc: WithMailboxLimit needs n >= 0")
	errBadName      = errors.New("proc: a process name must be valid UTF-8 and at most 16 KiB")
)

func parentPID(p *proc) PID {
	if p == nil {
		return PID{}
	}
	return p.pid
}

// Process is a goroutine with a mailbox of M and a cluster-wide PID.
//
// Receive, ReceiveTimeout and TrimMailbox belong to the process's own
// goroutine. Its other methods and a message's Reply may be called from
// any goroutine. A goroutine that sends or calls as the process acts as it,
// though: a send inherits the metadata of the message the process is
// handling at that moment, unless made with [WithOnlyMetadata], and a call shows the process as waiting on a
// reply. So a goroutine that feeds a process, one blocked on a read say,
// sends to it as the node instead:
//
//	_ = p.Addr().Send(ctx, p.Node(), m)
type Process[M proto.Message] struct{ *proc }

// Spawn starts fn as a process that accepts messages of type M, and returns
// its address once it is registered, without waiting for it to run. M may be
// a concrete type (one contract per process), an interface the accepted
// types implement, or proto.Message for an untyped process.
//
// The process ends when fn returns. One asked to exit ([Process.Exit],
// [Node.Exit]), or ended by a process it is linked to, exits with that
// reason, whatever fn returns. Otherwise its exit reason is
//   - "normal" if fn returns nil;
//   - the Reason of an [*ExitError] fn returns;
//   - [ReasonShutdown] if fn returns context.Canceled while the node stops;
//   - the text of any other error fn returns;
//   - "panic: …" if fn panics: the panic is recovered, and logged with its
//     stack;
//   - [ReasonGoexit] if fn calls runtime.Goexit.
//
// Spawn fails with
//   - [ErrNameTaken] if another process holds the name [WithName] gives;
//   - [ErrNodeStopped] once Stop has begun;
//   - an error of its own for an option it cannot honour: a name that cannot
//     travel, a negative [WithMailboxLimit], or [LinkParent] or [LinkChild],
//     which need a parent.
func (n *Node) Spawn[M proto.Message](fn func(*Process[M]) error, opts ...SpawnOption) (Addr[M], error) {
	a, _, err := spawn(n, fn, spawnOpts{}, opts, nil)
	return a, err
}

// Spawn starts fn as a process on p's node, like Node.Spawn, with p
// recorded as its parent. By itself that is for inspection: p does not
// monitor the child, and neither exits when the other does, unless
// LinkParent or LinkChild links them. A process that has exited spawns
// nothing: the error is ErrNoProc. Otherwise it fails as Node.Spawn does.
func (p *Process[M]) Spawn[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], error) {
	a, _, err := spawn(p.n, fn, spawnOpts{}, opts, p.proc)
	return a, err
}

// SpawnMonitor is Spawn, with the child monitored from p before it runs:
// however soon the child exits, p receives its Down with the real reason,
// never noproc. It is Erlang's spawn_monitor, and what a supervisor needs.
// A process that has exited spawns nothing: the error is ErrNoProc.
// Otherwise it fails as Node.Spawn does.
func (p *Process[M]) SpawnMonitor[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], Ref, error) {
	return spawn(p.n, fn, spawnOpts{monitor: true}, opts, p.proc)
}

// spawn starts fn on n, with o as opts complete it. parent, when set, is
// recorded as the child's parent, and monitors the child from before it runs
// if o.monitor is set, which only a parent sets; so are the links LinkParent
// and LinkChild ask for.
func spawn[M proto.Message](n *Node, fn func(*Process[M]) error, o spawnOpts, opts []SpawnOption, parent *proc) (Addr[M], Ref, error) {
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case parent == nil && (o.linkParent || o.linkChild):
		return Addr[M]{}, Ref{}, errNoParent
	case o.mailboxLimit < 0:
		return Addr[M]{}, Ref{}, errMailboxLimit
	case !validName(o.name):
		return Addr[M]{}, Ref{}, errBadName
	}
	p := newProc[M](n, o, parent)
	ref, err := n.admitChild(p, parent, o)
	if err != nil {
		p.cancel(nil)
		return Addr[M]{}, Ref{}, err
	}
	// It runs once the hooks have heard of it, even if one panics: it is
	// registered and counted, and Stop waits for it.
	defer func() { go p.run(func() error { return fn(&Process[M]{p}) }) }()
	for _, f := range n.hooks.spawn {
		f(p.info())
	}
	return Addr[M]{pid: p.pid}, ref, nil
}

// newProc builds the process spawn starts, which accepts M: its PID, labels
// and context. Nothing can reach it until admitChild registers it.
func newProc[M proto.Message](n *Node, o spawnOpts, parent *proc) *proc {
	typ := typeString[M]()
	if o.label == "" {
		o.label = typ
	}
	pid := PID{Node: n.id.Name, Incarnation: n.id.Incarnation, ID: n.nextID.Add(1)}
	pidText := pid.String()
	// The labels ride on the process's ctx, so that pprof.Do over its
	// Context adds to them rather than replacing them.
	ctx, cancel := context.WithCancelCause(pprof.WithLabels(n.ctx, profileLabels(pidText, o.name, o.label)))
	mbox := newMailbox()
	p := &proc{
		n:       n,
		pid:     pid,
		name:    o.name,
		label:   o.label,
		typ:     typ,
		parent:  parentPID(parent),
		mbox:    mbox,
		limit:   int64(o.mailboxLimit),
		inspect: o.inspect,
		accept:  func(m proto.Message) bool { _, ok := m.(M); return ok },
		ctx:     ctx,
		cancel:  cancel,
		started: mbox.born, // one clock for the busy time and the mailbox's stamps
	}
	p.log = n.log.With("pid", pidText, "label", o.label)
	p.ctx = context.WithValue(ctx, selfKey{}, &Process[proto.Message]{p})
	return p
}

// admitChild registers p, with the monitor and the links o asks of parent,
// and returns the monitor's Ref. It does it all in one critical section:
// under n.mu, with the parent's lock inside it (n.mu first, then a process's
// lock: the one order), a parent's exit either precedes the spawn, which then
// fails, or finds the child registered and its monitor and links in place.
// They exist before the child runs, so no exit on either side is missed.
func (n *Node) admitChild(p, parent *proc, o spawnOpts) (Ref, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if parent != nil {
		parent.mu.Lock()
		defer parent.mu.Unlock()
	}
	switch {
	case parent != nil && parent.exited:
		return Ref{}, ErrNoProc // a process that has exited spawns nothing
	case n.phase != phaseOpen:
		return Ref{}, ErrNodeStopped
	case n.names.get(o.name) != nil: // "" is never registered
		return Ref{}, ErrNameTaken
	}
	// Only a parent asks for these (see spawn).
	var ref Ref
	if o.monitor {
		ref = n.spawnWatch(p, parent, &parent.monitors)
	}
	if o.linkChild {
		n.spawnWatch(p, parent, &parent.links)
	}
	if o.linkParent {
		n.spawnWatch(parent, p, &p.links)
	}
	if o.name != "" {
		n.names.store(o.name, p)
	}
	n.procs.store(p)
	n.wg.Add(1)
	return ref, nil
}

// spawnWatch places a watch of watched by by, recorded in into, one of by's
// monitors or links, as Monitor and Link do, but with nothing to send: under
// admitChild's locks, n.mu and the parent's, while the child is not yet
// registered, so that nothing else reaches it.
func (n *Node) spawnWatch(watched, by *proc, into *map[Ref]monitorTarget) Ref {
	r := n.newRef()
	if *into == nil {
		*into = map[Ref]monitorTarget{}
	}
	(*into)[r] = monitorTarget{pid: watched.pid}
	if watched.watchers == nil {
		watched.watchers = map[Ref]watcher{}
	}
	watched.watchers[r] = watcher{pid: by.pid}
	return r
}

// ---------- Process[M] API ----------

// PID returns the process's PID.
func (p *proc) PID() PID { return p.pid }

// Node returns the node hosting the process.
func (p *proc) Node() *Node { return p.n }

// Addr returns the process's typed address.
func (p *Process[M]) Addr() Addr[M] { return Addr[M]{pid: p.pid} }

// Accepts reports whether m has a type the mailbox takes, even through
// [Self]. It does not check whether the process is alive or has room.
func (p *proc) Accepts(m proto.Message) bool { return p.accept(m) }

// Context is cancelled when the process is asked to exit, a process it is
// linked to ends it (it does not trap exits), its node stops, or it ends.
// context.Cause is then an *ExitError for the first two, or
// context.Canceled. It carries the process, which [Self] returns, and its
// pprof labels (ProfileLabel), which pprof.Do over it keeps, and over
// another context drops.
func (p *proc) Context() context.Context { return p.ctx }

// Self returns the process whose Context ctx is or derives from, a
// [Msg.Context] over it included, as an untyped view of the same process;
// nil for a context of no process, whose sends and calls fail and whose
// other methods panic. A handler that runs on the process's goroutine, an
// actor's say, reaches the process through it: its Log, its watches, its
// spawns, and the Caller it sends as. Receive belongs to the loop that runs
// the process, not to such a handler.
func Self(ctx context.Context) *Process[proto.Message] {
	p, _ := ctx.Value(selfKey{}).(*Process[proto.Message])
	return p
}

// Log returns the node's logger, Config.Logger.With("node", the node's
// name), with two attributes more, added by With: "pid", the process's PID
// as PID.String writes it, and "label", its label (WithLabel, the name of
// M's type by default). A handler can key on them as its WithAttrs sees
// them, under any group Config.Logger has open: to give one process a level
// of its own, say, which its Enabled answers for.
func (p *proc) Log() *slog.Logger { return p.log }

// SendTo delivers msg from the process to an untyped target, such as a Msg's
// From, as [Addr.Send] does to a typed one, and fails as it does. msg
// carries the metadata of the message the process is handling; its type is
// checked on delivery only. To a node with no link yet, it waits for the
// dial ([Config.DialTimeout]), unless dials to it are failing
// ([Config.DialBackoff]).
//
// It takes no ctx, as Exit takes none: the dial bounds the wait. The
// process's own Context would not do, since it ends when the process is
// asked to exit, which may still have sends to make. For a ctx of its own, a
// process sends through the address: AddrOf[proto.Message](to).Send(ctx, p, msg).
func (p *proc) SendTo(to Target, msg proto.Message) error {
	return p.n.send(context.Background(), p.pid, p, destOf(to), msg, p.outgoing(nil))
}

// Exit asks another process, anywhere, to terminate with reason, as
// Node.Exit does. A first exit to a node with no link yet waits for the dial
// as SendTo does, and, as SendTo, it takes no ctx. It is not trapped: a
// process that traps exits ends all the same.
func (p *proc) Exit(to Target, reason string) error {
	return p.n.exit(context.Background(), p.pid, to, reason)
}

// Parent returns the process that spawned p with Process.Spawn or
// SpawnMonitor, or the zero PID.
func (p *proc) Parent() PID { return p.parent }

// ---------- internals ----------

// typeString names M for display and as the default label. proto.Message is
// an alias, which reflect reports under its real name, protoreflect.ProtoMessage.
func typeString[M proto.Message]() string {
	if t := reflect.TypeFor[M](); t != reflect.TypeFor[proto.Message]() {
		return t.String()
	}
	return "proto.Message"
}

func (p *proc) run(fn func() error) {
	defer p.n.wg.Done()
	pprof.SetGoroutineLabels(p.ctx)
	reason := ReasonGoexit // what fn leaves when it neither returns nor panics
	defer func() {
		if asked, ok := exitReasonOf(p.ctx); ok {
			reason = asked
		}
		p.terminate(reason)
	}()
	defer func() {
		if r := recover(); r != nil {
			reason = fmt.Sprintf("panic: %v", r)
			p.log.Error("process panicked", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	reason = p.exitReason(fn()) // an error's methods are process code too
}

// profileLabels are a process's pprof labels: its label, PID and name.
func profileLabels(pid, name, label string) pprof.LabelSet {
	if name == "" {
		return pprof.Labels(ProfileLabel, label, ProfilePID, pid)
	}
	return pprof.Labels(ProfileLabel, label, ProfilePID, pid, ProfileName, name)
}

// unlabelled is f for a goroutine the node starts, whoever starts it: it
// drops the pprof labels the goroutine inherited.
func unlabelled(f func()) func() {
	return func() {
		pprof.SetGoroutineLabels(context.Background())
		f()
	}
}

func (p *proc) exitReason(err error) string {
	if reason, ok := exitReasonOf(p.ctx); ok {
		return reason
	}
	if ee, ok := errors.AsType[*ExitError](err); ok {
		if ee == nil {
			return "proc: nil *ExitError"
		}
		return ee.Reason
	}
	switch {
	case err == nil:
		return ReasonNormal
	case p.n.ctx.Err() != nil && errors.Is(err, context.Canceled):
		return ReasonShutdown
	default:
		return err.Error()
	}
}

func (p *proc) terminate(reason string) {
	var err error
	if reason != ReasonNormal {
		err = errors.New(reason)
	}
	p.endHandling(err)
	p.exiting.Store(true)
	// Exited and out of the registry in one step: whoever finds it exited
	// (Wait, a watch's noproc) finds its PID and name free.
	n := p.n
	n.mu.Lock()
	p.mu.Lock()
	p.exited = true
	watchers, monitors, links, open := p.watchers, p.monitors, p.links, p.open
	p.watchers, p.monitors, p.links, p.open = nil, nil, nil, nil
	n.names.delete(p.name) // only its holder's exit frees a name; before its PID (I46)
	n.procs.delete(p.pid.ID)
	n.exited++
	p.mu.Unlock()
	n.mu.Unlock()
	p.cancel(nil)

	// Whatever is still queued goes nowhere, and a call not yet answered
	// never will be: fail them now rather than let callers time out. The
	// dead letters are counted first, as deliver does: a caller woken here
	// sees its own. terminate runs on the process's goroutine, the mailbox's
	// consumer, so it may collect what Receive had swapped in but not taken.
	for _, it := range append(p.mbox.taken(), p.mbox.close()...) {
		if it.body != nil {
			n.deadLetter(it.from, p.pid, it.body, ReasonNoProc)
		}
	}
	for c, a := range open { // queued or taken
		_ = n.reply(c.from, c.ref, a, nil, procv1.Status_STATUS_NOPROC, "", false)
	}
	// The exit is reported before its watchers hear of it, so an observer
	// sees it before anything it causes: a supervisor's restart, say.
	for _, f := range n.hooks.exit {
		f(p.info(), reason)
	}
	var waits []Ref // the node's own, a Wait's: answered last (I43)
	for ref, w := range watchers {
		if w.pid.ID == 0 {
			waits = append(waits, ref)
			continue
		}
		_ = n.down(p.pid, w, ref.ID, reason, false)
	}
	for _, ref := range waits {
		_ = n.down(p.pid, watchers[ref], ref.ID, reason, false)
	}
	for ref, t := range monitors {
		_ = n.demonitor(t, ref.ID)
	}
	for ref, t := range links {
		_ = n.demonitor(t, ref.ID)
	}
}
