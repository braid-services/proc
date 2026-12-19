package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// watcher is who watches a process: its PID, and for a process of a peer,
// the inbound link the watch came by, which its Down cuts if it cannot go
// back (see routeOrCut).
type watcher struct {
	pid   PID
	via   *inLink
	named bool // a peer's, of a name: it learns from its Down whose that was
}

type monitorTarget struct {
	pid    PID
	name   string
	global string // the Global it was placed on, resolved to pid, for Down.Name
}

// target makes a monitorTarget the Target it was placed on: a name, with
// only its node in pid, or a PID.
func (t monitorTarget) target() (PID, string) { return t.pid, t.name }

// shown is the name a Down or an Exited of t carries: the Name or the global
// name it was placed by.
func (t monitorTarget) shown() string { return cmp.Or(t.name, t.global) }

// watchTarget resolves t as a watch is placed on it, a global name to the
// process that holds it.
func (n *Node) watchTarget(t Target) monitorTarget {
	t, global := n.resolveTarget(t)
	pid, name := t.target()
	return monitorTarget{pid: pid, name: name, global: global}
}

// newRef is a Ref of this node that none had before.
func (n *Node) newRef() Ref { return Ref{Node: n.id.Name, ID: n.nextRef.Add(1)} }

// Link links p to target, one way: when target exits, p is made to exit
// too, as Exit makes it, with target's reason, whatever it is, normal
// included. If p traps exits (see SetTrapExit), it receives a Msg with
// Exited set instead. A target that does not exist ends p with noproc, and
// one whose node cannot be reached, now or later, with noconnection. p's own
// exit does not affect target, which can link to p for that.
//
// Receive reports p's exit before queued mail, what target sent last
// included. For a target whose last message matters, a worker's result say,
// trap exits or use Monitor: the Exited or the Down comes after it.
//
// A second link to the same target is the same link. Linking to itself, or
// from a process that has exited, does nothing. A link fires at most once,
// and exactly once for a target that ended, does not exist, or cannot be
// reached (I31). To a node with no link yet, it waits for the dial
// ([Config.DialTimeout]), unless dials to it are failing
// ([Config.DialBackoff]); one it cannot reach has its link to this node
// cut, as for Monitor (I38).
func (p *proc) Link(target Target) {
	t := p.n.watchTarget(target)
	if p.is(t.pid, t.name) {
		return
	}
	ref := p.n.newRef()
	// On the wire a link is a monitor: only this node tells its Down from a
	// monitor's, so peers need nothing new.
	p.placeWatch(t, ref, func() bool {
		if p.hasLink(t) {
			return false
		}
		if p.links == nil {
			p.links = map[Ref]monitorTarget{}
		}
		p.links[ref] = t
		return true
	})
}

// is reports whether a target that resolved to pid and name addresses p: by
// its PID, or by its name on its node.
func (p *proc) is(pid PID, name string) bool {
	return pid == p.pid || (name != "" && name == p.name && pid.Node == p.n.id.Name)
}

// Unlink removes p's link to target, given as it was linked: a link placed
// by a Name goes by that Name, not by the PID behind it. A global name is
// not looked up again: the links placed by it go, whichever process it led
// to, since the name may have moved on since. An Exited already in the
// mailbox stays there. Unlinking a process of a peer with no link to this
// node waits for the dial, as Link does.
func (p *proc) Unlink(target Target) {
	var match func(monitorTarget) bool
	if g, ok := target.(globalTarget); ok && g.globalName() != "" {
		global := g.globalName()
		match = func(l monitorTarget) bool { return l.global == global }
	} else {
		t := p.n.watchTarget(target)
		match = func(l monitorTarget) bool { return l == t }
	}
	unlinked := map[Ref]monitorTarget{}
	p.mu.Lock()
	for ref, l := range p.links {
		if match(l) {
			unlinked[ref] = l
			delete(p.links, ref)
		}
	}
	p.mu.Unlock()
	for ref, l := range unlinked {
		_ = p.n.demonitor(l, ref.ID)
	}
}

// SetTrapExit sets whether p traps exits: whether the exit of a process it
// is linked to reaches it as a Msg with Exited set, rather than ending it.
// It takes effect for exits that arrive from then on. A request to exit,
// Process.Exit or Node.Exit, is never trapped.
func (p *proc) SetTrapExit(trap bool) { p.trapExit.Store(trap) }

// Monitor watches target. When it exits, or its node becomes unreachable,
// this process receives a Msg with Down set and the returned Ref. Monitoring
// a process that does not exist, or one a peer's Policy refuses, yields
// Down{Reason: "noproc"}. A monitor fires at most once, and exactly once for
// a target that ended, does not exist, or cannot be reached (I21). To a node
// with no link yet, it waits for the dial ([Config.DialTimeout]), unless
// dials to it are failing ([Config.DialBackoff]); one it cannot reach has
// its link to this node cut, so its watches of this node fire too (I38).
// A process that has exited monitors nothing: no Down comes for the Ref it
// returns.
func (p *proc) Monitor(target Target) Ref {
	t := p.n.watchTarget(target)
	ref := p.n.newRef()
	p.placeWatch(t, ref, func() bool {
		if p.monitors == nil {
			p.monitors = map[Ref]monitorTarget{}
		}
		p.monitors[ref] = t
		return true
	})
	return ref
}

// placeWatch sends p's monitor of target, or its link, which is the same on
// the wire, once record has recorded it under ref; record runs with p.mu
// held while p has not exited, and reports false to place nothing. A watch
// of a peer's process is recorded only once the link it goes on is known: a
// session with the peer that ends while it waits for a dial is not one it
// went on, so its end does not fire it. One that cannot be sent is Down at
// once, with noconnection, or with noproc if its target went with an earlier
// incarnation of the peer; one that gets no link to the peer cuts the
// peer's link to this node, current then, which is the session it would
// have gone on (I38). If p no longer holds it once it is sent, taken back by an
// Unlink or p's exit that may have come before it on target, it is taken
// back again, after it.
func (p *proc) placeWatch(target monitorTarget, ref Ref, record func() bool) {
	n := p.n
	pid := target.pid
	p.mu.Lock()
	exited := p.exited
	p.mu.Unlock()
	if exited {
		return
	}
	var l *outLink
	var err error
	if pid.Node != n.id.Name {
		l, err = n.getOut(context.Background(), pid.Node)
	}
	p.mu.Lock()
	placed := !p.exited && record()
	p.mu.Unlock()
	if !placed {
		return
	}
	if err == nil {
		err = n.monitor(p.pid, target, ref.ID, l)
	} else if le, ok := errors.AsType[*LinkError](err); ok {
		// The peer, which may reach this node, sees it as unreachable too.
		n.mu.RLock()
		in := n.known(pid.Node).in
		n.mu.RUnlock()
		if in != nil {
			in.abort(le.Err)
		}
	}
	if err != nil {
		reason := ReasonNoConnection
		if targetGone(err) {
			reason = ReasonNoProc
		}
		n.deliverDown(pid, p.pid, ref.ID, reason)
		return
	}
	if !p.holds(ref) {
		n.unmonitor(target, ref.ID, l)
	}
}

// holds reports whether p still holds the monitor or link ref.
func (p *proc) holds(ref Ref) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, monitored := p.monitors[ref]
	_, linked := p.links[ref]
	return monitored || linked
}

// Demonitor stops a monitor: once it returns, no Down with ref is received,
// not even one already in the mailbox, which Receive passes over, unseen by
// Hooks.OnReceive and uncounted in Info.Received (I37); until then it counts
// in the mailbox's depth and against its limit. Demonitoring a process of a
// peer with no link to this node waits for the dial, as Monitor does.
func (p *proc) Demonitor(ref Ref) {
	p.mu.Lock()
	t, ok := p.monitors[ref]
	delete(p.monitors, ref)
	delete(p.downs, ref)
	p.mu.Unlock()
	if ok {
		_ = p.n.demonitor(t, ref.ID)
	}
}

// due records that the monitor ref fired, its Down on its way to the
// mailbox. Called with p.mu held.
func (p *proc) due(ref Ref) {
	if p.downs == nil {
		p.downs = map[Ref]struct{}{}
	}
	p.downs[ref] = struct{}{}
}

// takeDue reports whether a Down with ref is still due, to be received, and
// takes it off the due ones: one Demonitor took back is passed over.
func (p *proc) takeDue(ref Ref) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.downs[ref]
	delete(p.downs, ref)
	return ok
}

// hasLink reports whether p is linked to t. Called with p.mu held.
func (p *proc) hasLink(t monitorTarget) bool {
	for _, l := range p.links {
		if l == t {
			return true
		}
	}
	return false
}

func (p *proc) addWatcher(ref Ref, w watcher) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.exited {
		return false
	}
	if p.watchers == nil {
		p.watchers = map[Ref]watcher{}
	}
	p.watchers[ref] = w
	return true
}

func (p *proc) removeWatcher(ref Ref) {
	p.mu.Lock()
	delete(p.watchers, ref)
	p.mu.Unlock()
}

// dropWatch removes the monitor or link ref, for a Down from a process of
// node: link says which it was. Only a watch of a process of node is its to
// end.
func (p *proc) dropWatch(ref Ref, node string) (t monitorTarget, link, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if t, ok = p.monitors[ref]; ok && t.pid.Node == node {
		delete(p.monitors, ref)
		p.due(ref)
		return t, false, true
	}
	if t, ok = p.links[ref]; ok && t.pid.Node == node {
		delete(p.links, ref)
		return t, true, true
	}
	return monitorTarget{}, false, false
}

// exitSignal delivers the exit of a process p is linked to: an Exited message
// if p traps exits, otherwise p's own end, with the same reason.
func (p *proc) exitSignal(from PID, name, reason string) {
	if p.trapExit.Load() {
		p.push(item{from: from, exited: &Exited{PID: from, Name: name, Reason: reason}})
		return
	}
	p.end(&ExitError{Reason: reason})
}

// end ends the process's ctx with cause and wakes its wait in receive, which
// waits on its mailbox alone.
func (p *proc) end(cause error) {
	p.exitComing()
	p.cancel(cause)
	p.mbox.signal()
}

// exitComing has receive report the exit before it takes any more mail.
// Called before the ctx ends, so that whoever saw it end finds it called;
// the first exit's cause is the ctx's, and only that one is reported so.
func (p *proc) exitComing() { p.exit.CompareAndSwap(exitNone, exitDue) }

// peerDown drops every monitor, link and watcher that crossed the link to
// peer, and returns the Downs to deliver and the links' exits.
func (p *proc) peerDown(peer string) (downs []Down, exits []Exited) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for ref, t := range p.monitors {
		if t.pid.Node == peer {
			delete(p.monitors, ref)
			p.due(ref)
			downs = append(downs, Down{Ref: ref, PID: t.pid, Name: t.shown(), Reason: ReasonNoConnection})
		}
	}
	for ref, t := range p.links {
		if t.pid.Node == peer {
			delete(p.links, ref)
			exits = append(exits, Exited{PID: t.pid, Name: t.shown(), Reason: ReasonNoConnection})
		}
	}
	for ref := range p.watchers {
		if ref.Node == peer {
			delete(p.watchers, ref)
		}
	}
	return downs, exits
}

// monitor places from's watch of to under ref: on a process of this node at
// once, with l nil, and on one of a peer over l, the link to it.
func (n *Node) monitor(from PID, to Target, ref uint64, l *outLink) error {
	pid, name := to.target()
	if l == nil {
		n.deliverMonitor(watcher{pid: from}, pid, name, ref)
		return nil
	}
	return l.send(watchEnv(procv1.Kind_KIND_MONITOR, from, pid, name, ref))
}

// watchEnv is the envelope of from's watch of pid or name under ref (kind
// KIND_MONITOR), or of its end (KIND_DEMONITOR), which ref tells and names
// no from.
func watchEnv(kind procv1.Kind, from, pid PID, name string, ref uint64) *outEnv {
	env := wire(kind, from, pid, name)
	env.Ref = ref
	return env
}

// unmonitor takes back the watch of to under ref, a process of this node's,
// as monitor placed it: at once on a process of this node, with l nil, and
// over l on one of a peer. A closed l takes nothing back, and need not: the
// peer drops the watches that came over a link once it has ended.
func (n *Node) unmonitor(to Target, ref uint64, l *outLink) {
	pid, name := to.target()
	if l == nil {
		n.deliverDemonitor(n.id.Name, pid, name, ref)
		return
	}
	_ = l.send(watchEnv(procv1.Kind_KIND_DEMONITOR, PID{}, pid, name, ref))
}

// demonitor takes back the watch of to under ref, a process of this node's,
// when the link it went on is not at hand, as for an Unlink or an exit: at
// once on a process of this node, and over the peer's link otherwise,
// dialing it if need be.
func (n *Node) demonitor(to Target, ref uint64) error {
	pid, name := to.target()
	if pid.Node == n.id.Name {
		n.deliverDemonitor(n.id.Name, pid, name, ref)
		return nil
	}
	return n.route(context.Background(), pid.Node, watchEnv(procv1.Kind_KIND_DEMONITOR, PID{}, pid, name, ref))
}

// down tells w, whose watch has ref, that the process it watches, from, is
// gone. dispatching is as for reply.
func (n *Node) down(from PID, w watcher, ref uint64, reason string, dispatching bool) error {
	if w.pid.Node == n.id.Name {
		n.deliverDown(from, w.pid, ref, reason)
		return nil
	}
	if !w.named {
		from = PID{} // it knows whom it watches
	}
	env := wire(procv1.Kind_KIND_DOWN, from, w.pid, "")
	env.Ref, env.Reason = ref, wireText(reason)
	return n.routeOrCut(w.pid.Node, env, w.via, dispatching)
}

// downNoProc answers w's watch of watched that found no process to place it
// on, as dispatch does: it never waits for a dial (see routeOrCut).
func (n *Node) downNoProc(watched PID, w watcher, ref uint64) {
	_ = n.down(watched, w, ref, ReasonNoProc, true)
}

// deliverMonitor places w's monitor, or its link, under ref on a process of
// this node.
func (n *Node) deliverMonitor(w watcher, to PID, name string, ref uint64) {
	p := n.lookup(to, name)
	if p == nil || !p.addWatcher(Ref{Node: w.pid.Node, ID: ref}, w) {
		n.downNoProc(to, w, ref)
	}
}

// deliverDemonitor takes back the watch of to that a process of node placed
// under ref.
func (n *Node) deliverDemonitor(node string, to PID, name string, ref uint64) {
	if p := n.lookup(to, name); p != nil {
		p.removeWatcher(Ref{Node: node, ID: ref})
	}
}

func (n *Node) deliverDown(from, to PID, ref uint64, reason string) {
	if to.ID == 0 && from.Node == n.id.Name { // the node's own, from a process of it: a Wait
		if ch := n.takeWaiter(ref); ch != nil {
			ch <- reason // its one place, kept for this
		}
		return
	}
	p := n.lookup(to, "")
	if p == nil {
		return
	}
	r := Ref{Node: n.id.Name, ID: ref}
	t, link, ok := p.dropWatch(r, from.Node)
	if !ok {
		return // demonitored or unlinked meanwhile, or not from's to end
	}
	if t.name == "" { // placed on a PID
		from = t.pid
	}
	if link {
		p.exitSignal(from, t.shown(), reason)
		return
	}
	p.push(item{from: from, down: &Down{Ref: r, PID: from, Name: t.shown(), Reason: reason}})
}

// Wait waits until a process of this node exits, or ctx is done, and
// returns its exit reason, or ctx's error: what a program that runs its
// services under one supervisor needs to stop when it gives up, and, after
// Exit, to know it is down. The target is a PID, a Name or a global name;
// one that no process of this node holds, or that has exited, is ErrNoProc,
// so after Exit it says the process is gone already. Once Wait returns a
// reason or ErrNoProc, the process is out of the registry: Node.Process
// does not find it, and its name is free. Once it returns the reason, the
// process's other watchers have its Down too, so a call to one made then
// comes after it; ErrNoProc says no such thing of a process that had just
// exited. A PID or a Name with no node is taken as this node's. A process
// of a peer is
// an error: Wait is a watch placed without a process, which only a process
// of this node can carry.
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
	ref := n.newRef()
	ch := make(chan string, 1)
	n.waitersMu.Lock()
	n.waiters[ref.ID] = ch
	n.waitersMu.Unlock()
	if !p.addWatcher(ref, watcher{pid: n.PID()}) {
		n.takeWaiter(ref.ID)
		return "", ErrNoProc
	}
	select {
	case reason := <-ch:
		return reason, nil
	case <-ctx.Done():
		p.removeWatcher(ref)
		n.takeWaiter(ref.ID)
		return "", ctx.Err()
	}
}

// takeWaiter removes the Wait waiting on ref and returns its channel, or nil
// if it has given up or been answered.
func (n *Node) takeWaiter(ref uint64) chan<- string {
	n.waitersMu.Lock()
	defer n.waitersMu.Unlock()
	ch := n.waiters[ref]
	delete(n.waiters, ref)
	return ch
}
