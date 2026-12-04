package proc

import (
	"context"
	"errors"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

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
		n.deliver(pid, name, item{from: from, body: body, md: md}, nil)
		return nil
	}
	env := wire(procv1.Kind_KIND_SEND, from, pid, name)
	env.Metadata = maps.Clone(md) // the frame's own (I33)
	if err := n.encode(env, body); err != nil {
		return err
	}
	return n.route(ctx, pid.Node, env)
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
// wait for the dial. Sends and calls through an address, and the node's
// Exit, pass their caller's ctx; everything else passes
// context.Background(): replies, monitors, Downs, a process's SendTo and
// Exit wait for the dial, which Config.DialTimeout bounds.
// While dials to node are backed off, route fails at once.
func (n *Node) route(ctx context.Context, node string, env *procv1.Envelope) error {
	l, err := n.getOut(ctx, node)
	if err != nil {
		return err
	}
	return l.send(env)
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
		l := n.known(node).out
		if l == nil && n.phase != phaseStopped {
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
