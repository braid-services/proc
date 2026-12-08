package proc

import (
	"cmp"
	"context"
	"errors"
	"maps"

	"google.golang.org/protobuf/proto"
)

// Addr is a typed address: a PID, a Name or a Global, plus the message type
// M the process behind it accepts. The type is checked at compile time for
// local and remote sends alike; it is verified again on delivery, because
// types do not cross the wire. An Addr is a plain value, which any goroutine
// may use.
type Addr[M proto.Message] struct {
	pid    PID
	name   string
	global string // a Global's name, resolved on each send
}

// AddrOf types an untyped target. Nothing checks that the process behind it
// really accepts M until a message is delivered. An Addr of a Global stays
// one: each send resolves the name afresh.
func AddrOf[M proto.Message](t Target) Addr[M] {
	return Addr[M](destOf(t))
}

// Named addresses the process registered as name on node.
func Named[M proto.Message](node, name string) Addr[M] {
	return Addr[M]{pid: PID{Node: node}, name: name}
}

// PID returns the address's PID; it is zero but for Node when the address is
// a name, and zero for a Global's.
func (a Addr[M]) PID() PID { return a.pid }

// Node returns the node the address points at, or "" for a Global's, which
// each send resolves.
func (a Addr[M]) Node() string { return a.pid.Node }

// Name returns the registered name, or "" for a PID address. For an address
// of a Global, it is the global name.
func (a Addr[M]) Name() string { return cmp.Or(a.global, a.name) }

// String formats the address as its PID, Name or Global does.
func (a Addr[M]) String() string {
	if a.global != "" {
		return Global{a.global}.String()
	}
	if a.name != "" {
		return Name{Node: a.pid.Node, Name: a.name}.String()
	}
	return a.pid.String()
}

func (a Addr[M]) target() (PID, string) { return a.pid, a.name }
func (a Addr[M]) globalName() string    { return a.global }

// Call sends req to the address and waits for its reply, typed as R:
//
//	resp, err := addr.Call[*orderspb.Reserved](ctx, from, &orderspb.Order{…})
//
// from is the [Node], or a [Process] calling from its handler. req carries
// ctx's metadata; from a process, merged over that of the message it is
// handling, unless ctx comes from [WithOnlyMetadata]. The callee sees ctx's deadline as the call's ([Msg.Context]).
// The reply does not pass through the caller's mailbox, so a call never
// reorders a process's messages.
//
// Call may be made from any goroutine. It waits until the reply comes, ctx
// ends, or Stop gives up on it; a process calling itself from its own
// goroutine waits for one of the last two. To a peer with no link yet, it
// first waits for the dial ([Config.DialTimeout]), unless dials to it are
// failing ([Config.DialBackoff]).
//
// Call returns
//   - [ErrType] if the callee does not take req's type, or replies with
//     another type than R;
//   - a [*RemoteError] if the handler replied with an error;
//   - [ErrNoProc] if the callee is gone, exits before answering, or a peer's
//     [Policy] refuses the call;
//   - [ErrMailboxFull] if the callee's mailbox is full ([WithMailboxLimit]):
//     it never saw req;
//   - [ErrTooLarge] if a req to a peer, or its reply, encodes larger than
//     the sending node's [Config.MaxMessageSize];
//   - a [*LinkError] if the peer cannot be reached: Unsent set means req
//     never left;
//   - [ErrNodeStopped] if the call is to a peer once the node has stopped,
//     or still waits when Stop gives up on it;
//   - ctx's error if ctx ends first, when req may have been handled; a ctx
//     already done sends nothing;
//   - an error of its own if req cannot be encoded, or the address names no
//     node, or one whose name is not valid ([Config.Name]).
//
// A contract package can write its protocol once, a method per operation on
// its own address type, which names R so callers do not:
//
//	type StockAddr struct{ proc.Addr[*Command] }
//
//	func (s StockAddr) Reserve(ctx context.Context, from proc.Caller, r *Reserve) (*Reserved, error) {
//		return s.Call[*Reserved](ctx, from, &Command{Op: &Command_Reserve{Reserve: r}})
//	}
//
// and then, from a node or from inside a process alike:
//
//	reserved, err := stock.Reserve(ctx, p, &Reserve{Sku: "apple", Qty: 2})
func (a Addr[M]) Call[R proto.Message](ctx context.Context, from Caller, req M) (R, error) {
	o := originOf(ctx, from)
	if o.n == nil {
		var zero R
		return zero, errNoSender
	}
	return typed[R](o.n.doCall(ctx, o.from, o.p, a.dest(), req, o.md))
}

// Send delivers m to the address, from the [Node] or a [Process], and
// returns once m is queued; it may be called from any goroutine. m carries
// ctx's metadata; from a process, merged over that of the message it is
// handling, unless ctx comes from [WithOnlyMetadata]. ctx bounds only the wait for the dial to a peer with no link yet
// ([Config.DialTimeout]); while dials to it are failing, Send does not wait
// ([Config.DialBackoff]). A process of this node gets m itself, not a copy,
// as a callee gets a Call's req: a sender that changes m once sent clones it
// first.
//
// A nil error does not say m arrived: a message to a process that does not
// exist is a dead letter, not an error. An error says m was not sent:
//   - [ErrTooLarge] if m, to a peer, encodes larger than
//     [Config.MaxMessageSize];
//   - an error of its own if m cannot be encoded, or the address names no
//     node, or one whose name is not valid ([Config.Name]);
//   - a [*LinkError], Unsent set, if the peer cannot be reached or its link
//     is full ([ErrLinkBusy]);
//   - ctx's error, if ctx ends before the dial does;
//   - [ErrNodeStopped], to a peer once the node has stopped.
func (a Addr[M]) Send(ctx context.Context, from Caller, m M) error {
	o := originOf(ctx, from)
	if o.n == nil {
		return errNoSender
	}
	return o.n.send(ctx, o.from, o.p, a.dest(), m, o.md)
}

// Caller is who sends or calls through Addr.Call and Addr.Send: a *Node, or
// a *Process from inside its handler. Only this package implements it. A
// nil Caller, or a nil *Process, which [Self] returns for a context of no
// process, sends nothing: the send or the call fails.
type Caller interface {
	origin(ctx context.Context) origin
}

// origin is what the send path needs of a sender: its node, the PID the
// message is from, the process when one sends it, and the metadata to carry.
type origin struct {
	n    *Node
	from PID
	p    *proc
	md   Metadata
}

func (n *Node) origin(ctx context.Context) origin {
	return origin{n: n, from: n.PID(), md: MetadataFrom(ctx)}
}

// errNoSender is the error of a send or a call by a nil Caller or *Process.
var errNoSender = errors.New("proc: a nil Caller sends nothing; Self of a context of no process is nil")

// originOf is from's origin; with no node for a nil from.
func originOf(ctx context.Context, from Caller) origin {
	if from == nil {
		return origin{}
	}
	return from.origin(ctx)
}

func (p *Process[M]) origin(ctx context.Context) origin {
	if p == nil {
		return origin{}
	}
	return p.proc.origin(ctx)
}

func (p *proc) origin(ctx context.Context) origin {
	md := MetadataFrom(ctx)
	if ctx.Value(onlyKey{}) == nil {
		md = p.outgoing(md)
	}
	return origin{n: p.n, from: p.pid, p: p, md: md}
}

// dest is a target as the send path carries it: a plain value, where a
// Target would be boxed on the heap for every message.
type dest struct {
	pid    PID
	name   string
	global string
}

func (a Addr[M]) dest() dest { return dest(a) }

func destOf(t Target) dest {
	pid, name := t.target()
	d := dest{pid: pid, name: name}
	if g, ok := t.(globalTarget); ok {
		d.global = g.globalName()
	}
	return d
}

// typed asserts a reply to the type the caller asked for. A reply of another
// type is ErrType, the same error a caller gets when the callee rejects the
// request's type.
func typed[R proto.Message](res callResult) (R, error) {
	var zero R
	if res.err != nil {
		return zero, res.err
	}
	r, ok := res.body.(R)
	if !ok {
		return zero, ErrType
	}
	return r, nil
}

type (
	mdKey     struct{}
	onlyKey   struct{}
	selfKey   struct{}
	senderKey struct{}
)

// WithMetadata returns a context carrying md, merged over any metadata already
// in ctx. Every send and call made with ctx carries it; from a process,
// merged over the metadata the process inherited, unless ctx comes from
// [WithOnlyMetadata].
func WithMetadata(ctx context.Context, md Metadata) context.Context {
	if old := MetadataFrom(ctx); len(old) > 0 {
		merged := maps.Clone(old)
		maps.Copy(merged, md)
		md = merged
	}
	return context.WithValue(ctx, mdKey{}, md)
}

// WithOnlyMetadata returns a context carrying md alone: a send or call made
// with it carries md, not merged over metadata already in ctx, nor, from a
// process, over the metadata the process inherited. A WithMetadata over it
// merges over md, and it and every context derived from it still inherit
// nothing. A process that forwards what it received, with the metadata it
// came with, sends it so.
func WithOnlyMetadata(ctx context.Context, md Metadata) context.Context {
	return context.WithValue(context.WithValue(ctx, mdKey{}, md), onlyKey{}, true)
}

// MetadataFrom returns the metadata carried by ctx, or nil.
func MetadataFrom(ctx context.Context) Metadata {
	md, _ := ctx.Value(mdKey{}).(Metadata)
	return md
}
