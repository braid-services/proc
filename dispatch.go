package proc

import (
	"time"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// deliver queues a message, or a call (it.ref set), for a process of this
// node, or answers for it if there is none that takes it. reply is what a
// caller of this node waits on (see callLocal). With w set, the process is
// owed its signal in w, unless its mailbox is bounded, which drains as it
// fills; with none, it is signalled at once.
func (n *Node) deliver(to PID, name string, it item, reply chan<- callResult, w *wakes) {
	p := n.lookup(to, name)
	if p == nil {
		n.undelivered(to, it, reply, ReasonNoProc, procv1.Status_STATUS_NOPROC)
		return
	}
	if !p.Accepts(it.body) {
		n.undelivered(p.pid, it, reply, ReasonType, procv1.Status_STATUS_TYPE)
		return
	}
	quiet := w != nil && p.limit == 0
	var queued, full bool
	if it.ref == 0 {
		queued, full = p.offer(it, quiet)
	} else {
		queued, full = p.queueCall(it, reply, quiet)
	}
	switch {
	case queued && quiet:
		w.add(p.mbox)
	case queued:
	case full:
		n.undelivered(p.pid, it, reply, ReasonMailboxFull, procv1.Status_STATUS_MAILBOX_FULL)
	default:
		n.undelivered(p.pid, it, reply, ReasonNoProc, procv1.Status_STATUS_NOPROC)
	}
}

// undelivered counts it, which went to to, a dead letter for reason, and, if
// it is a call, refuses it with status: its caller of this node waits on
// reply.
func (n *Node) undelivered(to PID, it item, reply chan<- callResult, reason string, status procv1.Status) {
	n.deadLetter(it.from, to, it.body, reason)
	if it.ref != 0 {
		n.refuseCall(it.from, it.ref, answerTo{ch: reply, via: it.via}, status)
	}
}

func (n *Node) deliverExit(to PID, name, reason string) {
	if p := n.lookup(to, name); p != nil {
		p.end(&ExitError{Reason: reason})
	}
}

func (n *Node) deadLetter(from, to PID, body proto.Message, reason string) {
	n.deadLetters.Add(1)
	for _, f := range n.hooks.deadLetter {
		f(from, to, body, reason)
	}
	n.log.Debug("dead letter", "from", from, "to", to, "reason", reason, "type", typeName(body))
}

// dispatch handles an envelope that arrived on via, the inbound link from
// peer, with a body of type bt: its sender is a process of peer, its target
// one of this node, each as the two nodes run now. pol, the link's Policy,
// judges what the peer asks; what it refuses is answered as for a process
// that does not exist. An answer that cannot go back cuts
// via (see routeOrCut). With w set, a process queued to is owed its signal
// in w (see deliver).
func (n *Node) dispatch(via *inLink, peer NodeID, pol Policy, env *procv1.Envelope, bt bodyType, w *wakes) {
	from := PID{Node: peer.Name, Incarnation: peer.Incarnation, ID: env.GetFromId()}
	to := PID{Node: n.id.Name, Incarnation: n.id.Incarnation, ID: env.GetToId()}
	name, ref := env.GetToName(), env.GetRef()
	if name != "" {
		to = PID{Node: n.id.Name}
	}
	if op := opOf(env.GetKind()); pol != nil && op != 0 && !n.admits(pol, op, to, name) {
		n.deadLetter(from, to, nil, ReasonDenied)
		switch op {
		case OpCall:
			n.refuseCall(from, ref, answerTo{via: via}, procv1.Status_STATUS_NOPROC)
		case OpMonitor:
			n.downNoProc(to, watcher{pid: from, via: via}, ref)
		}
		return
	}
	switch env.GetKind() {
	case procv1.Kind_KIND_SEND:
		n.dispatchSend(from, to, name, env, bt, w)
	case procv1.Kind_KIND_CALL:
		n.dispatchCall(via, from, to, name, env, bt, w)
	case procv1.Kind_KIND_REPLY:
		n.dispatchReply(peer.Name, env, bt)
	case procv1.Kind_KIND_MONITOR:
		n.deliverMonitor(watcher{from, via, name != ""}, to, name, ref)
	case procv1.Kind_KIND_DEMONITOR:
		n.deliverDemonitor(peer.Name, to, name, ref)
	case procv1.Kind_KIND_DOWN:
		if from.ID == 0 { // no process held the name
			from = PID{Node: peer.Name}
		}
		n.deliverDown(from, to, ref, env.GetReason())
	case procv1.Kind_KIND_EXIT:
		n.deliverExit(to, name, env.GetReason())
	}
}

// dispatchSend delivers a peer's message, or, if its body does not decode,
// counts it a dead letter (ReasonType).
func (n *Node) dispatchSend(from, to PID, name string, env *procv1.Envelope, bt bodyType, w *wakes) {
	body, err := decodeBody(env.GetBody(), bt)
	if err != nil {
		n.log.Warn("undecodable message", "err", err)
		n.deadLetter(from, to, nil, ReasonType)
		return
	}
	n.deliver(to, name, item{from: from, body: body, md: env.GetMetadata()}, nil, w)
}

// dispatchCall delivers a peer's call, with the deadline its timeout gives,
// or, if its body does not decode, counts it a dead letter (ReasonType) and
// answers it as a callee that does not take its type would (ErrType).
func (n *Node) dispatchCall(via *inLink, from, to PID, name string, env *procv1.Envelope, bt bodyType, w *wakes) {
	ref := env.GetRef()
	body, err := decodeBody(env.GetBody(), bt)
	if err != nil {
		n.log.Warn("undecodable call", "err", err)
		n.deadLetter(from, to, nil, ReasonType)
		n.refuseCall(from, ref, answerTo{via: via}, procv1.Status_STATUS_TYPE)
		return
	}
	it := item{from: from, body: body, md: env.GetMetadata(), ref: ref, via: via}
	if t := env.GetTimeoutNanos(); t > 0 {
		it.deadline = unixNanos(time.Now().Add(time.Duration(t)))
	}
	n.deliver(to, name, it, nil, w)
}

// dispatchReply hands a peer's reply to the call of this node's it answers.
// A body that does not decode fails the call with ErrType.
func (n *Node) dispatchReply(peer string, env *procv1.Envelope, bt bodyType) {
	var body proto.Message
	if bt.name != "" {
		var err error
		if body, err = decodeBody(env.GetBody(), bt); err != nil {
			n.deliverReply(peer, env.GetRef(), nil, procv1.Status_STATUS_TYPE, "")
			return
		}
	}
	n.deliverReply(peer, env.GetRef(), body, env.GetStatus(), env.GetReason())
}
