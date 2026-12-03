package proc

import (
	"time"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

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
			_ = n.reply(p.pid, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_MAILBOX_FULL, "", true)
		}
	default:
		n.deadLetter(it.from, p.pid, it.body, ReasonNoProc)
		if it.ref != 0 {
			_ = n.reply(p.pid, it.from, it.ref, answerTo{ch: reply, via: it.via}, nil, procv1.Status_STATUS_NOPROC, "", true)
		}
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
		// Noted before the call is taken, so that a caller giving up
		// meanwhile still knows the watch to take back.
		if id := env.GetWatchedId(); id != 0 {
			n.noteWatched(to, ref, PID{Node: peer, Incarnation: env.GetFromIncarnation(), ID: id})
		}
		var body proto.Message
		if env.GetBodyType() != "" {
			var err error
			if body, err = decodeBody(env); err != nil {
				n.deliverReply(peer, ref, nil, procv1.Status_STATUS_TYPE, "")
				return
			}
		}
		n.deliverReply(peer, ref, body, env.GetStatus(), env.GetReason())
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
