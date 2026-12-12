package proc

import (
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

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
	if !p.accept(it.body) {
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
// peer: its sender is a process of peer, its target one of this node. pol,
// the link's Policy, judges what the peer asks; what it refuses is answered
// as for a process that does not exist. An answer that cannot go back cuts
// via (see routeOrCut). With w set, a process queued to is owed its signal
// in w (see deliver).
func (n *Node) dispatch(via *inLink, peer string, pol Policy, env *procv1.Envelope, mt protoreflect.MessageType, w *wakes) {
	from := PID{Node: peer, Incarnation: env.GetFromIncarnation(), ID: env.GetFromId()}
	to := PID{Node: n.id.Name, Incarnation: env.GetToIncarnation(), ID: env.GetToId()}
	name, ref := env.GetToName(), env.GetRef()
	if op := opOf(env.GetKind()); pol != nil && op != 0 && !n.admits(pol, op, to, name) {
		n.deadLetter(from, to, nil, ReasonDenied)
		switch op {
		case OpCall:
			n.refuseCall(from, ref, answerTo{via: via}, procv1.Status_STATUS_NOPROC)
		case OpMonitor:
			n.downNoProc(to, from, ref, via)
		}
		return
	}
	switch env.GetKind() {
	case procv1.Kind_KIND_SEND:
		n.dispatchSend(from, to, name, env, mt, w)
	case procv1.Kind_KIND_CALL:
		n.dispatchCall(via, from, to, name, env, mt, w)
	case procv1.Kind_KIND_REPLY:
		n.dispatchReply(peer, to, env, mt)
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

// dispatchSend delivers a peer's message, or, if its body does not decode,
// counts it a dead letter (ReasonType).
func (n *Node) dispatchSend(from, to PID, name string, env *procv1.Envelope, mt protoreflect.MessageType, w *wakes) {
	body, err := decodeBody(env, mt)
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
func (n *Node) dispatchCall(via *inLink, from, to PID, name string, env *procv1.Envelope, mt protoreflect.MessageType, w *wakes) {
	ref := env.GetRef()
	body, err := decodeBody(env, mt)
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
// A reply to a call of an earlier incarnation of this node, whose refs this
// one reuses, is dropped: its caller is gone. A body that does not decode
// fails the call with ErrType.
func (n *Node) dispatchReply(peer string, to PID, env *procv1.Envelope, mt protoreflect.MessageType) {
	if to.Incarnation != n.id.Incarnation {
		return
	}
	var body proto.Message
	if env.GetBodyType() != "" {
		var err error
		if body, err = decodeBody(env, mt); err != nil {
			n.deliverReply(peer, env.GetRef(), nil, procv1.Status_STATUS_TYPE, "")
			return
		}
	}
	n.deliverReply(peer, env.GetRef(), body, env.GetStatus(), env.GetReason())
}
