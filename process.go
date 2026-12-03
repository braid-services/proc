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
	mbox    *queue[item]
	limit   int64 // WithMailboxLimit; 0 is none
	sys     chan inspectReq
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

	received, sent atomic.Uint64
	callsInFlight  atomic.Int32
	state          atomic.Uint32
	lastMsg        atomic.Pointer[string]
	trapExit       atomic.Bool

	// busy is the time not spent waiting in receive, by sinceStart: while
	// waiting, -1 less the total; otherwise when the current stretch began
	// less the total before it.
	busy      atomic.Int64
	busySince atomic.Int64 // by sinceStart: the last wait's end or batch taken
	waits     int          // receives waiting, one inside another's inspect; the process's goroutine only

	// mu guards what follows. Taken inside Node.mu, never around it; two
	// processes' locks are held at once only under Node.mu held exclusively
	// (see WatchedBy).
	mu       sync.Mutex
	exited   bool
	watchers map[Ref]watcher       // who monitors me, or is linked to me
	monitors map[Ref]monitorTarget // whom I monitor
	links    map[Ref]monitorTarget // whom I am linked to: one per target
	awaiting map[Ref]*awaited      // watches my calls asked for, until they are answered
	open     map[openCall]answerTo // calls queued or taken, not yet answered
}

// SpawnOption configures Node.Spawn, Process.Spawn and Process.SpawnMonitor.
type SpawnOption func(*spawnOpts)

type spawnOpts struct {
	name                  string
	label                 string
	inspect               func() map[string]string
	linkParent, linkChild bool
	watchedBy             *heldCall
	mailboxLimit          int
}

// WithName registers the process under name on its node before it runs.
// The name is held until the process exits; while another process holds it,
// spawning fails with ErrNameTaken. A name must be valid UTF-8 and at most
// 16 KiB, so that peers can address it, or the spawn fails.
func WithName(name string) SpawnOption { return func(o *spawnOpts) { o.name = name } }

// WithLabel tags the process with a low-cardinality label, the key metrics
// aggregate by. Defaults to the type of M.
func WithLabel(label string) SpawnOption { return func(o *spawnOpts) { o.label = label } }

// WithInspect lets the process publish what it currently believes. fn runs
// on the process's own goroutine, inside Receive, so it may read the
// process's state without locking. A panic in fn is the process's own: it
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
// receives an Exited if it traps exits. With LinkParent as well, the two are
// linked both ways, as Erlang's spawn_link does. Node.Spawn refuses it.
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
// Receive and ReceiveTimeout belong to the process's own goroutine. Its
// other methods may be called from any goroutine: other goroutines may send
// and call as the process, spawn, monitor and link as it, ask another
// process to exit, and use its PID, Addr, Node, Context and Log; a message's
// Reply works from anywhere. A send from another goroutine inherits the
// metadata of whatever
// message the process is handling at that moment, and a Call made there
// shows the process as waiting on a reply, so a goroutine that feeds a
// process, one blocked on a read say, sends to it as the node instead:
//
//	_ = p.Addr().Send(ctx, p.Node(), m)
type Process[M proto.Message] struct{ *proc }

// Spawn starts fn as a process that accepts messages of type M, and returns
// its address once it is registered, without waiting for it to run. The
// process ends when fn returns; nil means exit reason "normal", otherwise the
// error text is the reason. A process asked to exit (Exit), or ended by a
// process it is linked to, exits with that reason whatever fn returns; an
// *ExitError returned gives its Reason, and context.Canceled returned while
// the node stops gives ReasonShutdown. A panic is recovered, logged with its
// stack, and becomes reason "panic: …"; runtime.Goexit is ReasonGoexit.
//
// M may be a concrete type (one contract per process), an interface the
// accepted types implement, or proto.Message for an untyped process.
//
// Spawn fails with ErrNameTaken for a name WithName gives that another
// process holds, with ErrNodeStopped once Stop has begun, and with an error
// that says why for an option it cannot honour: a name that cannot travel, a
// negative WithMailboxLimit, LinkParent or LinkChild, which need a parent, or
// a WatchedBy whose call cannot take the watch.
func (n *Node) Spawn[M proto.Message](fn func(*Process[M]) error, opts ...SpawnOption) (Addr[M], error) {
	a, _, err := spawn(n, fn, opts, nil, false)
	return a, err
}

// Spawn starts fn as a process on p's node, like Node.Spawn, with p
// recorded as its parent. By itself that is for inspection: p does not
// monitor the child, and neither exits when the other does, unless
// LinkParent or LinkChild links them. A process that has exited spawns
// nothing: the error is ErrNoProc. Otherwise it fails as Node.Spawn does.
func (p *Process[M]) Spawn[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], error) {
	a, _, err := spawn(p.n, fn, opts, p.proc, false)
	return a, err
}

// SpawnMonitor is Spawn, with the child monitored from p before it runs:
// however soon the child exits, p receives its Down with the real reason,
// never noproc. It is Erlang's spawn_monitor, and what a supervisor needs.
// A process that has exited spawns nothing: the error is ErrNoProc.
// Otherwise it fails as Node.Spawn does.
func (p *Process[M]) SpawnMonitor[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], Ref, error) {
	return spawn(p.n, fn, opts, p.proc, true)
}

// spawn starts fn on n. parent, when set, is recorded as the child's parent,
// and monitors the child from before it runs if monitor is set, which only
// a parent sets; so are the links LinkParent and LinkChild ask for, and the
// watch WatchedBy places.
func spawn[M proto.Message](n *Node, fn func(*Process[M]) error, opts []SpawnOption, parent *proc, monitor bool) (Addr[M], Ref, error) {
	var o spawnOpts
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
	// The process holding the call WatchedBy places a watch for is locked
	// beside the parent, when it is another one.
	var taker *proc
	if w := o.watchedBy; w != nil {
		if err := w.check(n); err != nil {
			return Addr[M]{}, Ref{}, err
		}
		if w.taker != parent {
			taker = w.taker
		}
	}
	typ := typeString[M]()
	if o.label == "" {
		o.label = typ
	}
	id := n.nextID.Add(1)
	pid := PID{Node: n.id.Name, Incarnation: n.id.Incarnation, ID: id}
	pidText := pid.String()
	// The labels ride on the process's ctx, so that pprof.Do over its
	// Context adds to them rather than replacing them.
	ctx, cancel := context.WithCancelCause(pprof.WithLabels(n.ctx, profileLabels(pidText, o.name, o.label)))
	p := &proc{
		n:       n,
		pid:     pid,
		name:    o.name,
		label:   o.label,
		typ:     typ,
		parent:  parentPID(parent),
		mbox:    newQueue[item](true),
		limit:   int64(o.mailboxLimit),
		sys:     make(chan inspectReq),
		inspect: o.inspect,
		accept:  func(m proto.Message) bool { _, ok := m.(M); return ok },
		ctx:     ctx,
		cancel:  cancel,
		started: time.Now(),
	}
	p.log = n.log.With("pid", pidText, "label", o.label)

	// One critical section admits the child: under n.mu, with the parent's
	// lock inside it (n.mu first, then a process's lock: the one order), a
	// parent's exit either precedes the spawn, which then fails, or finds the
	// child registered and its monitor and links in place. They exist before
	// the child runs, so no exit on either side is missed. So does the watch
	// of a call's caller, which the call's answer then names.
	n.mu.Lock()
	if parent != nil {
		parent.mu.Lock()
	}
	if taker != nil {
		taker.mu.Lock()
	}
	var err error
	switch {
	case parent != nil && parent.exited:
		err = ErrNoProc // a process that has exited spawns nothing
	case n.stopping:
		err = ErrNodeStopped
	case n.names[o.name] != nil: // "" is never registered
		err = ErrNameTaken
	case o.watchedBy != nil:
		err = o.watchedBy.taker.watchFor(o.watchedBy.c, p) // p runs nowhere yet: it needs no lock
	}
	if taker != nil {
		taker.mu.Unlock()
	}
	var ref Ref
	if err == nil { // monitor and the links come with a parent
		watch := func(watched, by *proc, into *map[Ref]monitorTarget) Ref {
			r := Ref{Node: n.id.Name, ID: n.nextRef.Add(1)}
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
		if monitor {
			ref = watch(p, parent, &parent.monitors)
		}
		if o.linkChild {
			watch(p, parent, &parent.links)
		}
		if o.linkParent {
			watch(parent, p, &p.links)
		}
	}
	if parent != nil {
		parent.mu.Unlock()
	}
	if err != nil {
		n.mu.Unlock()
		cancel(nil)
		return Addr[M]{}, Ref{}, err
	}
	if o.name != "" {
		n.names[o.name] = p
	}
	n.procs[id] = p
	n.wg.Add(1)
	n.mu.Unlock()
	n.spawned.Add(1)
	// It runs once the hooks have heard of it, even if one panics: it is
	// registered and counted, and Stop waits for it.
	defer func() { go p.run(func() error { return fn(&Process[M]{p}) }) }()
	if n.hooks != nil {
		n.hooks.OnSpawn(p.info())
	}
	return Addr[M]{pid: p.pid}, ref, nil
}

// ---------- Process[M] API ----------

// PID returns the process's PID.
func (p *proc) PID() PID { return p.pid }

// Node returns the node hosting the process.
func (p *proc) Node() *Node { return p.n }

// Addr returns the process's typed address.
func (p *Process[M]) Addr() Addr[M] { return Addr[M]{pid: p.pid} }

// Context is cancelled when the process is asked to exit, a process it is
// linked to ends it (it does not trap exits), its node stops, or it ends.
// context.Cause is then an *ExitError for the first two, or
// context.Canceled. It carries the process's pprof labels (ProfileLabel),
// which pprof.Do over it keeps, and over another context drops.
func (p *proc) Context() context.Context { return p.ctx }

// Log returns the node's logger, Config.Logger.With("node", the node's
// name), with two attributes more, added by With: "pid", the process's PID
// as PID.String writes it, and "label", its label (WithLabel, the name of
// M's type by default). A handler can key on them as its WithAttrs sees
// them, under any group Config.Logger has open: to give one process a level
// of its own, say, which its Enabled answers for.
func (p *proc) Log() *slog.Logger { return p.log }

// SendTo delivers msg from the process to an untyped target, such as a Msg's
// From, as Addr.Send does to a typed one, carrying the metadata of the
// message the process is handling. A first send to a node with no link yet
// waits for the dial, up to Config.DialTimeout, unless dials to it are
// failing (Config.DialBackoff). The target's type is checked on delivery
// only. It fails as Addr.Send does.
//
// It takes no ctx, as Exit takes none: a process carries its own, the
// metadata it inherits and the node's DialTimeout. Its own Context would be
// no better, since it ends as the process is asked to exit, when a process
// may still have a send to make. For a ctx of its own, a process sends
// through the address: AddrOf[proto.Message](to).Send(ctx, p, msg).
func (p *proc) SendTo(to Target, msg proto.Message) error {
	return p.n.send(context.Background(), p.pid, p, destOf(to), msg, p.outgoing(nil))
}

// CallTo calls an untyped target, such as a Msg's From, from the process, as
// Addr.Call does a typed one, and types the reply as R.
func (p *Process[M]) CallTo[R proto.Message](ctx context.Context, to Target, req proto.Message) (R, error) {
	return typed[R](p.n.doCall(ctx, p.pid, p.proc, destOf(to), req, p.outgoing(MetadataFrom(ctx)), 0, nil))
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
	p.setState(StateRunning)
	err := errGoexit // what fn leaves when it neither returns nor panics
	defer func() { p.terminate(p.exitReason(err)) }()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			p.log.Error("process panicked", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	err = fn()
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

// errGoexit is the exit of a process whose function called runtime.Goexit.
var errGoexit = errors.New(ReasonGoexit)

func (p *proc) exitReason(err error) string {
	if reason, ok := exitReasonOf(p.ctx); ok {
		return reason
	}
	if ee, ok := errors.AsType[*ExitError](err); ok {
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
	p.setState(StateExiting)
	p.mu.Lock()
	p.exited = true
	watchers, monitors, links, open := p.watchers, p.monitors, p.links, p.open
	p.watchers, p.monitors, p.links, p.awaiting, p.open = nil, nil, nil, nil, nil
	p.mu.Unlock()
	p.cancel(nil)

	n := p.n
	n.mu.Lock()
	delete(n.procs, p.pid.ID)
	delete(n.names, p.name) // only its holder's exit frees a name
	n.mu.Unlock()
	n.exited.Add(1)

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
		_ = n.reply(p.pid, c.from, c.ref, a, nil, procv1.Status_STATUS_NOPROC, "", false)
	}
	// The exit is reported before its watchers hear of it, so an observer
	// sees it before anything it causes: a supervisor's restart, say.
	if n.hooks != nil {
		n.hooks.OnExit(p.info(), reason)
	}
	for ref, w := range watchers {
		_ = n.down(p.pid, w.pid, ref.ID, reason, w.via, false)
	}
	for ref, t := range monitors {
		_ = n.demonitor(p.pid, t, ref.ID)
	}
	for ref, t := range links {
		_ = n.demonitor(p.pid, t, ref.ID)
	}
}
