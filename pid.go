package proc

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// PID identifies a process anywhere in the cluster. It is a plain comparable
// value that can travel inside messages (see Proto).
type PID struct {
	Node        string // the name of the process's node
	Incarnation uint64 // the node's incarnation when it spawned the process
	ID          uint64 // the process's number there, in spawn order (I44); 0 is the node's own (Node.PID)
}

// String formats p as <node.incarnation.id>.
func (p PID) String() string {
	return "<" + p.Node + "." + itoa(p.Incarnation) + "." + itoa(p.ID) + ">"
}

func itoa(v uint64) string { return strconv.FormatUint(v, 10) }

// NodeID names one incarnation of a node.
type NodeID struct {
	Name        string
	Incarnation uint64
}

// String formats n as name#incarnation.
func (n NodeID) String() string { return n.Name + "#" + itoa(n.Incarnation) }

// IsZero reports whether p is the zero PID.
func (p PID) IsZero() bool { return p == PID{} }

// Proto returns p as a braid.proc.v1.PID, for a PID that travels inside an
// application's own messages; nil for the zero PID.
func (p PID) Proto() *procv1.PID {
	if p.IsZero() {
		return nil
	}
	return &procv1.PID{Node: p.Node, Incarnation: p.Incarnation, Id: p.ID}
}

// PIDFromProto returns the PID a braid.proc.v1.PID holds: the zero PID for nil.
func PIDFromProto(p *procv1.PID) PID {
	return PID{Node: p.GetNode(), Incarnation: p.GetIncarnation(), ID: p.GetId()}
}

func (p PID) target() (PID, string) { return p, "" }

// Name addresses a process by the name it holds on a node (WithName). One
// with no Node reaches nothing: a send, call or exit to it fails, and a
// monitor or link of it fires at once, with noconnection. Node.Wait alone
// takes an empty Node as this node.
type Name struct {
	Node string
	Name string
}

// String formats n as {name@node}.
func (n Name) String() string        { return "{" + n.Name + "@" + n.Node + "}" }
func (n Name) target() (PID, string) { return PID{Node: n.Node}, n.Name }

// Target is anything a message can be addressed to: a PID, a Name, an Addr
// or a Global. Only this package implements it.
type Target interface {
	target() (pid PID, name string)
}

// Ref identifies a watch: a monitor, a link, or Node.Wait's. Monitor
// returns a monitor's, and its Down carries it; the others stay inside the
// node. The refs one Node makes are unique to it.
type Ref struct {
	Node string // the watching node
	ID   uint64
}

// String formats r as #node.id.
func (r Ref) String() string { return "#" + r.Node + "." + strconv.FormatUint(r.ID, 10) }

// Down is delivered to a watcher when the process it monitors exits, does
// not exist, or its node becomes unreachable.
type Down struct {
	Ref Ref // the monitor's, as Monitor or SpawnMonitor returned it
	// PID is the process that exited. For a monitor placed by name, when no
	// process held the name or its node became unreachable, which process
	// it would have been is not known: PID has only its Node, and Name says
	// what was monitored.
	PID  PID
	Name string // the registered or global name, when the monitor was placed by one
	// Reason is the process's exit reason, ReasonNoProc for one that did not
	// exist, or ReasonNoConnection for one whose node could not be reached.
	Reason string
}

// Exited is what a process that traps exits (see Process.SetTrapExit)
// receives when a process it is linked to exits, or that process's node
// becomes unreachable; a process that does not trap exits ends instead. See
// Process.Link.
type Exited struct {
	// PID is the process that exited. For a link placed by name, when no
	// process held the name or its node became unreachable, which process
	// it would have been is not known: PID has only its Node, and Name says
	// what was linked to.
	PID  PID
	Name string // the registered or global name, when the link was placed by one
	// Reason is the process's exit reason, ReasonNoProc for one that did not
	// exist, or ReasonNoConnection for one whose node could not be reached.
	Reason string
}

// Metadata is propagated with every message and call, unchanged by proc:
// trace context, tenant, anything the application's interceptors would
// carry. A send or call to a peer fails if a key or value is not valid
// UTF-8.
//
// A send or call to a peer copies the map, so its frame has its own. One to
// a process of this node does not: it hands over the map as it hands over
// the message, and that map may be the one given to [WithMetadata] or
// [WithOnlyMetadata], the one [Hooks].OnSend returned, or the one the
// sending process inherited.
// OnReceive is given it, and [Msg.Metadata] is what OnReceive returned. So
// neither sender nor receiver may change a map once sent.
type Metadata map[string]string

// The reasons proc itself gives: for an exit, in a Down, an Exited or
// Hooks.OnExit, and for a dead letter, in Hooks.OnDeadLetter. Applications
// use any string.
const (
	ReasonNormal       = "normal"       // the process's function returned nil
	ReasonNoProc       = "noproc"       // no such process: a watch of it, or a dead letter to it
	ReasonNoConnection = "noconnection" // its node could not be reached, or a link broke with the message on it
	ReasonShutdown     = "shutdown"     // its node stopped, and it returned the error Receive gave
	ReasonGoexit       = "goexit"       // the process's function called runtime.Goexit
	ReasonType         = "type"         // a dead letter the process does not take, or that did not decode
	ReasonDenied       = "denied"       // a dead letter a peer's Policy refused
	ReasonMailboxFull  = "mailbox full" // a dead letter a full mailbox refused (see WithMailboxLimit)
)

// The errors proc returns, matched with errors.Is.
var (
	// ErrNoProc says that the process a call, Wait or Inspect names does not
	// exist, or exited before it answered, or that a peer's Policy refused
	// the call. A spawn from a process that has exited fails with it too.
	ErrNoProc = errors.New("proc: no such process")
	// ErrNoConnection is what every *LinkError matches: a peer could not be
	// reached, or its link broke.
	ErrNoConnection = errors.New("proc: no connection to node")
	// ErrLinkBusy is the Err of a *LinkError, its Unsent set, for a message or
	// call refused by a link that holds as much as Config.MaxQueued or
	// MaxQueuedBytes allows.
	ErrLinkBusy = errors.New("proc: link queue full")
	// ErrMailboxFull fails a call that a mailbox bounded by WithMailboxLimit
	// refused, before it was queued.
	ErrMailboxFull = errors.New("proc: mailbox full")
	// ErrTooLarge fails a message or call to a peer, or a reply to one, that
	// encodes larger than Config.MaxMessageSize.
	ErrTooLarge = errors.New("proc: message too large")
	// ErrNameTaken fails a spawn WithName of a name another process of the
	// node holds.
	ErrNameTaken = errors.New("proc: name already registered")
	// ErrNodeStopped fails Start and Spawn once Stop has begun, a send to a
	// peer once the node has stopped, and a call Stop gave up on.
	ErrNodeStopped = errors.New("proc: node stopped")
	// ErrNotCall fails Reply given a message that is not a call.
	ErrNotCall = errors.New("proc: message is not a call")
	// ErrType fails a call of a type the process does not take, or one
	// answered with another type than the caller asked for.
	ErrType = errors.New("proc: process does not accept this message type")
)

// RemoteError is the error a Call handler returned, carried back to the
// caller. Only its text crosses the wire, so errors.Is matches it by its
// text: a handler that answers with a sentinel error, one of proc's or
// its own, gives the caller an error that is that sentinel to errors.Is.
type RemoteError struct{ Msg string }

// Error returns Msg.
func (e *RemoteError) Error() string { return e.Msg }

// Is reports whether target has the error's text; see RemoteError.
func (e *RemoteError) Is(target error) bool { return e.Msg == target.Error() }

// ExitError is the cause of a process's context, and the error Receive
// returns, when it was asked to exit (Exit), or a process it is linked to
// ended it; Reason is the reason it exits with.
type ExitError struct{ Reason string }

// Error returns "proc: exit: " and the reason.
func (e *ExitError) Error() string { return "proc: exit: " + e.Reason }

func exitReasonOf(ctx context.Context) (string, bool) {
	if ee, ok := errors.AsType[*ExitError](context.Cause(ctx)); ok {
		return ee.Reason, true
	}
	return "", false
}

// LinkError reports that a link to a peer closed or could not open; Err says
// why.
type LinkError struct {
	Peer string // the peer's node name
	Err  error
	// Unsent reports that the message never left this node, so sending it
	// again cannot deliver it twice: the peer could not be reached, dials to
	// it are backed off, or its link was full (ErrLinkBusy). Otherwise it
	// may have been handled: a Call whose link broke while it waited for the
	// reply.
	Unsent bool
}

// Error names the peer and Err.
func (e *LinkError) Error() string { return fmt.Sprintf("proc: link to %s: %v", e.Peer, e.Err) }

// Unwrap returns Err.
func (e *LinkError) Unwrap() error { return e.Err }

// Is reports true for ErrNoConnection: every link failure is one, a full
// link's included.
func (*LinkError) Is(target error) bool { return target == ErrNoConnection }
