package proc

import (
	"errors"

	"google.golang.org/protobuf/proto"
)

// awaited is a watch a call of the process asked for, with CallMonitor or
// CallLink, until the call has its answer, which says what it watches.
type awaited struct {
	node string // the callee's, where the watched process runs
	link bool
	// watched is the process the answer names, set just before the answer
	// reaches the caller: the answer itself carries no more than a call's.
	watched PID
	// down is set by a Down that came before the answer: the watched process
	// exited at once, or node became unreachable. It waits for the answer,
	// which says whether the call worked, and so whether it is delivered.
	down   bool
	reason string
}

// WatchedBy places the watch m's caller asked for, a monitor or a link (see
// Addr.CallMonitor and Addr.CallLink), on the child, before it runs, as
// SpawnMonitor places its monitor: however soon the child exits, the caller
// hears of it with the real reason, never noproc. The answer to m names the
// child to the caller, and brings the watch only if it is not an error: a call
// that fails leaves no watch behind. For a caller that asked for none,
// WatchedBy does nothing.
//
// m must be a call a process of the spawning node holds and has not answered
// yet, whose watch is not placed yet (see Msg.Watch); otherwise the spawn
// fails, with ErrNotCall for a message that is not a call.
func WatchedBy[M proto.Message](m Msg[M]) SpawnOption {
	h := m.held()
	return func(o *spawnOpts) {
		if h.c.ref == 0 || h.watch {
			o.watchedBy = &h
		}
	}
}

// heldCall is a call as WatchedBy and Msg.Watch see it: who made it, its ref,
// which is its watch's too, and the process that holds it.
type heldCall struct {
	c     openCall
	watch bool
	taker *proc
}

// check is what makes a call's watch impossible to place on a process of n
// before any lock is taken.
func (h *heldCall) check(n *Node) error {
	switch {
	case h.c.ref == 0:
		return ErrNotCall
	case h.taker.n != n:
		return errHeldElsewhere
	}
	return nil
}

var (
	errHeldElsewhere = errors.New("proc: the call's watch goes on a process of the node that holds it")
	errAnswered      = errors.New("proc: the call is answered already, so its watch cannot be placed")
	errWatchPlaced   = errors.New("proc: the call's watch is placed already")
)

// Watch places the watch m's caller asked for, a monitor or a link (see
// Addr.CallMonitor and Addr.CallLink), on pid, a process of this node that
// runs: for a call answered with a process that was running already, as
// WatchedBy places it on one spawned for the call. From then on, the caller
// hears of pid's exit, if the answer to m is not an error. For a caller that
// asked for none, Watch does nothing.
//
// It is ErrNotCall for a message that is not a call, and ErrNoProc when pid
// has exited, or is not of the node that holds m. A call answered already, or
// whose watch is placed already, is an error too.
func (m Msg[M]) Watch(pid PID) error {
	switch {
	case m.ref == 0:
		return ErrNotCall
	case !m.watch:
		return nil
	}
	t := m.taker
	n := t.n
	n.mu.Lock()
	defer n.mu.Unlock()
	w := n.procs[pid.ID]
	if w == nil || w.pid != pid {
		return ErrNoProc
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if w != t {
		w.mu.Lock()
		defer w.mu.Unlock()
	}
	return t.watchFor(openCall{m.From, m.ref}, w)
}

func (m Msg[M]) held() heldCall {
	return heldCall{c: openCall{m.From, m.ref}, watch: m.watch, taker: m.taker}
}

// watchFor places the watch the open call c asked for on w, for c's caller,
// and records it on the call, whose answer names w. Called with n.mu held
// exclusively, and the locks of p, which holds c, and of w, unless w runs
// nowhere yet.
func (p *proc) watchFor(c openCall, w *proc) error {
	a, open := p.open[c]
	switch {
	case !open:
		return errAnswered
	case !a.watched.IsZero():
		return errWatchPlaced
	case w.exited:
		return ErrNoProc
	}
	if w.watchers == nil {
		w.watchers = map[Ref]watcher{}
	}
	w.watchers[Ref{Node: c.from.Node, ID: c.ref}] = watcher{pid: c.from, via: a.via}
	a.watched = w.pid
	p.open[c] = a
	return nil
}

// awaitWatch records the watch a call of p asks for under ref, before the
// call leaves, so that a Down that comes before the answer waits for it. It
// reports false if p has exited.
func (p *proc) awaitWatch(ref Ref, node string, link bool) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.exited {
		return false
	}
	if p.awaiting == nil {
		p.awaiting = map[Ref]*awaited{}
	}
	p.awaiting[ref] = &awaited{node: node, link: link}
	return true
}

// noteWatched records that the answer to p's call under ref names watched,
// the process the callee placed the watch on: only a process of the node
// the call went to.
func (p *proc) noteWatched(ref Ref, watched PID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if a := p.awaiting[ref]; a != nil && a.node == watched.Node {
		a.watched = watched
	}
}

// settleWatch settles the watch a call of p asked for under ref, once the
// call has its answer: ok if the call worked. A call that worked leaves p
// watching the process its answer names from then on, and a Down that came
// before the answer is delivered now, after it; a callee that placed none
// makes it Down at once, with noproc. A call that failed leaves no watch,
// and its Down, if one came, is dropped.
//
// A call that ended before its answer came (its ctx did), or whose caller
// exited meanwhile, cannot know the process the answer names: the watch the
// callee placed stays on that process until it exits, and its Down is then
// dropped.
func (p *proc) settleWatch(ref Ref, ok bool) {
	p.mu.Lock()
	a := p.awaiting[ref]
	delete(p.awaiting, ref)
	if a == nil { // p exited while the call waited
		p.mu.Unlock()
		return
	}
	t := monitorTarget{pid: a.watched}
	reason, fire := "", false // a reason may be empty: fire says one is due
	switch {
	case !ok || a.link && !t.pid.IsZero() && p.hasLink(t):
		// The call failed, or p was linked to the process already: "a
		// second link to the same target is the same link". A watch the
		// callee placed all the same is taken back.
		p.mu.Unlock()
		if !t.pid.IsZero() {
			_ = p.n.demonitor(p.pid, t, ref.ID)
		}
		return
	case t.pid.IsZero():
		t.pid, reason, fire = PID{Node: a.node}, ReasonNoProc, true
	case a.down:
		reason, fire = a.reason, true
	case a.link:
		if p.links == nil {
			p.links = map[Ref]monitorTarget{}
		}
		p.links[ref] = t
	default:
		if p.monitors == nil {
			p.monitors = map[Ref]monitorTarget{}
		}
		p.monitors[ref] = t
	}
	p.mu.Unlock()
	switch {
	case !fire:
	case a.link:
		p.exitSignal(t.pid, "", reason)
	default:
		p.push(item{from: t.pid, down: &Down{Ref: ref, PID: t.pid, Reason: reason}})
	}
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
