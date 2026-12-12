package proc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// hookSend runs OnSend. md is final: a process's inherited metadata was
// merged in by the method that sent (see proc.outgoing).
func (n *Node) hookSend(from PID, sender *proc, pid PID, name string, body proto.Message, md Metadata, call bool) (Metadata, Done) {
	if len(n.hooks.send) == 0 { // no SendInfo to build
		return md, nil
	}
	s := SendInfo{From: from, To: pid, ToName: name, Body: body, Call: call, Remote: pid.Node != n.id.Name}
	if sender != nil {
		s.FromLabel = sender.label
	}
	return thread(n.hooks.send, s, md)
}

// noNode is why a send, call or exit to pid, or to name, goes nowhere when
// it names no node: only Wait takes such a target as this node's.
func noNode(pid PID, name string) error {
	if name != "" {
		return fmt.Errorf("proc: %v names no node", Name{Name: name})
	}
	return fmt.Errorf("proc: %v names no node", pid)
}

func (n *Node) send(ctx context.Context, from PID, sender *proc, to dest, body proto.Message, md Metadata) (err error) {
	to = n.resolveDest(to)
	pid, name := to.pid, to.name
	if pid.Node == "" {
		return noNode(pid, name)
	}
	md, done := n.hookSend(from, sender, pid, name, body, md, false)
	if done != nil {
		defer func() { done(err) }()
	}
	if sender != nil {
		sender.sent.Add(1)
	}
	if pid.Node == n.id.Name {
		n.deliver(pid, name, item{from: from, body: body, md: md}, nil, nil)
		return nil
	}
	env := wire(procv1.Kind_KIND_SEND, from, pid, name)
	env.Metadata = maps.Clone(md) // the frame's own (I33)
	if err := n.encode(env, body); err != nil {
		return err
	}
	if err := n.route(ctx, pid.Node, env); !targetGone(err) {
		return err
	}
	n.deadLetter(from, pid, body, ReasonNoProc) // as its node would find it
	return nil
}

func (n *Node) exit(ctx context.Context, from PID, to Target, reason string) error {
	to, _ = n.resolveTarget(to)
	pid, name := to.target()
	if pid.Node == "" {
		return noNode(pid, name)
	}
	if pid.Node == n.id.Name {
		n.deliverExit(pid, name, reason)
		return nil
	}
	env := wire(procv1.Kind_KIND_EXIT, from, pid, name)
	env.Reason = wireText(reason)
	if err := n.route(ctx, pid.Node, env); !targetGone(err) {
		return err
	}
	return nil
}

// route queues env on the link to node, dialing it if needed. ctx bounds the
// wait for the dial. Sends and calls through an address, and the node's
// Exit, pass their caller's ctx; everything else passes
// context.Background(): replies, monitors, Downs, a process's SendTo and
// Exit wait for the dial, which Config.DialTimeout bounds.
// While dials to node are backed off, route fails at once. It is ErrNoProc
// if env's target went with an earlier incarnation of node (see
// outLink.reaches).
func (n *Node) route(ctx context.Context, node string, env *outEnv) error {
	l, err := n.getOut(ctx, node)
	if err != nil {
		return err
	}
	return l.send(env)
}

// routeOrCut routes a reply or a Down. If the peer cannot be reached (a
// *LinkError), it cuts via, the link the request came by, so that the peer
// sees this node as unreachable instead of waiting for the answer (I13); a
// nil via cuts nothing. dispatching says the caller dispatches a frame of
// via and holds it: an answer to a peer with no link yet is then queued on
// the dial, not waited for (I12). docs/DESIGN.md says why, for both.
func (n *Node) routeOrCut(node string, env *outEnv, via *inLink, dispatching bool) error {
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
	if targetGone(err) {
		return nil // who asked went with its node
	}
	return err
}
