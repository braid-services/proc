package proc

import (
	"context"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// AdmitAll is a Config.Admit that admits every peer, with no Policy: for a
// network where whoever can reach the node's gRPC server is trusted, since
// such a peer may claim any node name and exit any process. Elsewhere an
// Admit of the application's checks the peer's credentials, as Config's
// mutual-TLS example does.
func AdmitAll(context.Context, NodeID) (Policy, error) { return nil, nil }

// Op is what a peer asks of a process on this node, as a Policy sees it.
type Op uint8

// The requests a Policy judges. Replies, Downs and demonitors are not among
// them: they answer, or take back, what was asked, and always pass.
//
//nomutant:arithmetic-base iota - 1 overflows Op, which does not compile
const (
	OpSend    Op = iota + 1 // a message
	OpCall                  // a call
	OpMonitor               // a monitor, or a link, which travels as one
	OpExit                  // a request to exit
)

// String names o: "send", "call", "monitor" or "exit".
func (o Op) String() string {
	switch o {
	case OpSend:
		return "send"
	case OpCall:
		return "call"
	case OpMonitor:
		return "monitor"
	case OpExit:
		return "exit"
	}
	return "op(" + itoa(uint64(o)) + ")"
}

// Policy says what a peer may ask of this node's processes: op of the process
// registered under name, or, for one the peer addresses by PID, under the
// name it was spawned with ("" if none). [Config.Admit] returns one per
// inbound link, which judges everything the peer sends over it for as long
// as the link lasts.
//
// A request it refuses is answered as if the process did not exist, and
// counted as a dead letter with reason [ReasonDenied]:
//   - a call fails with [ErrNoProc];
//   - a monitor or a link gets Down{noproc};
//   - a message or an exit is dropped.
//
// It runs on the goroutine that reads the link, for every request on it, so
// it should not block; one Policy serving several links runs on each of
// theirs at once.
type Policy func(op Op, name string) bool

// opOf is the request an envelope of kind makes, or 0 for one a Policy does
// not judge.
func opOf(kind procv1.Kind) Op {
	switch kind {
	case procv1.Kind_KIND_SEND:
		return OpSend
	case procv1.Kind_KIND_CALL:
		return OpCall
	case procv1.Kind_KIND_MONITOR:
		return OpMonitor
	case procv1.Kind_KIND_EXIT:
		return OpExit
	}
	return 0
}

// admits says whether pol, which is not nil, lets the peer ask op of the
// process to, or name. A process addressed by PID is judged by the name it
// was spawned with; one that does not exist is let through, for delivery to
// answer as noproc, as it would anyway.
func (n *Node) admits(pol Policy, op Op, to PID, name string) bool {
	if name == "" {
		p := n.lookup(to, "")
		if p == nil {
			return true
		}
		name = p.name
	}
	return pol(op, name)
}
