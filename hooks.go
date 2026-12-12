package proc

import (
	"context"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
)

// SendInfo describes a message or call about to leave its sender.
type SendInfo struct {
	From      PID           // the sending process, or the node's own PID
	FromLabel string        // "" when sent from outside any process
	To        PID           // To.ID is 0 when the target is a name; a Global's is the PID it resolved to
	ToName    string        // the name the target is addressed by, "" for a PID or a Global
	Body      proto.Message // the message, or the call's request
	Call      bool          // a Call, which ends when answered
	Remote    bool          // the target is on another node
}

// ReceiveInfo describes a message a process has just taken from its mailbox.
type ReceiveInfo struct {
	PID    PID           // the process
	Label  string        // its label (WithLabel)
	From   PID           // as Msg.From
	Body   proto.Message // nil for a Down or an Exited
	Down   *Down
	Exited *Exited
	Call   bool // the sender waits for a Reply
	// Waited is how long its batch waited in the mailbox: from when the
	// batch's first item was queued until the process took it, the same for
	// each message of the batch, and exact for a batch of one. 0 for a Down
	// or an Exited.
	Waited time.Duration
}

// Done ends what a hook started. For a send it runs once the message is
// handed to delivery, with the error Send returns; for a call, once the call
// returns, with its error; for a received message, when the process next
// calls Receive (nil) or exits (nil if normally, else its reason).
type Done func(err error)

// Hooks is a tap for observability: each field a hook, nil for none.
// Config.Hooks lists any number of them, each with only the fields it
// uses, run in the order listed. Fields may be added in a minor release:
// write a Hooks with its fields named.
//
// Every hook is called synchronously on the goroutine doing the work,
// several at once, and never with the node's or a process's lock held (I23),
// so it must be cheap and safe for concurrent use. A hook may inspect the
// node ([Node.Info], [Node.Processes], [Node.Process]), but not otherwise
// call back into it: it can run while a peer's link is dispatched or torn
// down, and Stop, Disconnect, or a send, call or watch that dials the peer
// would wait for that to end, and so for the hook.
//
// OnSpawn, OnExit, OnLinkUp, OnLinkDown, OnMemberUp and OnMemberDown each
// run once the change they report shows in the node's snapshots, so one
// taken after the hook began shows that change or a later one (I39).
//
// OnSend and OnReceive return the metadata to use from then on, which is how
// trace context propagates: OnSend may add to what leaves, and what
// OnReceive returns is what the process's own sends inherit while it handles
// the message. Each is given what the one listed before it returned, and the
// Done functions they return run in reverse order, so the first's span
// encloses the others'. Neither may modify md, which may be shared; return a
// copy to change it.
type Hooks struct {
	// OnSpawn runs on the spawning goroutine once the process is
	// registered, which Processes and Process then list, before it runs.
	OnSpawn func(Info)
	// OnExit runs on the exiting process's goroutine once its function has
	// returned and it has left the registry, which Processes and Process
	// then no longer list, before its watchers hear of it.
	OnExit func(info Info, reason string)
	// OnSend runs on the sender's goroutine for each Send and Call to an
	// address that names a node, before the message goes.
	OnSend func(s SendInfo, md Metadata) (Metadata, Done)
	// OnReceive runs on the process's goroutine as Receive takes an item:
	// a message, a call, a Down or an Exited.
	OnReceive func(r ReceiveInfo, md Metadata) (Metadata, Done)
	// OnDeadLetter runs when a message could not be delivered: no such
	// process (ReasonNoProc), wrong type (ReasonType), refused by a peer's
	// Policy (ReasonDenied) or a full mailbox (ReasonMailboxFull), or queued
	// on a link that broke before or while writing it (ReasonNoConnection).
	// A message that could not be sent at all is not one: its sender gets
	// the error. body is nil for a message that could not be decoded, or
	// that a peer's Policy refused.
	OnDeadLetter func(from, to PID, body proto.Message, reason string)
	// OnLinkUp runs when a session with peer begins: its first link, either
	// way, comes up, once Info has listed it. OnLinkDown runs when the
	// session ends: the peer is declared down, Info lists none of the
	// session's links, and err says why. Each session's OnLinkUp comes before its
	// OnLinkDown, and a link that breaks and comes back while the other way
	// stays up is neither.
	OnLinkUp   func(peer NodeID)
	OnLinkDown func(peer NodeID, err error)
	// OnMemberUp runs when Members comes to list a member, or lists it
	// changed: new, a newer incarnation, or the same with other metadata.
	// OnMemberDown runs when one listed goes: reported down, or replaced by
	// an incarnation that cannot be listed; m is the member as Members had
	// it. Both run on the goroutine reading the Membership,
	// once Members reflects the event, for this node too once it is
	// reported; an event that changes nothing runs neither. m.Metadata is
	// the map Members shares: do not modify it.
	OnMemberUp   func(m Member)
	OnMemberDown func(m Member)
	// OnContext runs in each call of Msg.Context, on the goroutine calling
	// it, given the context it made, which carries the message's metadata and
	// sender, and md, the message's metadata: what it returns is what the
	// code handling the message is handed. A tracer puts the span handling
	// the message in it, so that what that code starts with the context is
	// its child. md is the message's own map: do not modify it. It returns
	// a non-nil context: ctx itself when it has nothing to add.
	OnContext func(ctx context.Context, md Metadata) context.Context
}

// hooks are Config.Hooks by kind, each in Config's order, the nil ones left
// out: a node does the work a kind needs only when one is set.
type hooks struct {
	spawn      []func(Info)
	exit       []func(Info, string)
	send       []func(SendInfo, Metadata) (Metadata, Done)
	receive    []func(ReceiveInfo, Metadata) (Metadata, Done)
	deadLetter []func(PID, PID, proto.Message, string)
	linkUp     []func(NodeID)
	linkDown   []func(NodeID, error)
	memberUp   []func(Member)
	memberDown []func(Member)
	context    []func(context.Context, Metadata) context.Context
}

// newHooks sorts the funcs of hs by kind.
func newHooks(hs []Hooks) hooks {
	var h hooks
	for _, x := range hs {
		if x.OnSpawn != nil {
			h.spawn = append(h.spawn, x.OnSpawn)
		}
		if x.OnExit != nil {
			h.exit = append(h.exit, x.OnExit)
		}
		if x.OnSend != nil {
			h.send = append(h.send, x.OnSend)
		}
		if x.OnReceive != nil {
			h.receive = append(h.receive, x.OnReceive)
		}
		if x.OnDeadLetter != nil {
			h.deadLetter = append(h.deadLetter, x.OnDeadLetter)
		}
		if x.OnLinkUp != nil {
			h.linkUp = append(h.linkUp, x.OnLinkUp)
		}
		if x.OnLinkDown != nil {
			h.linkDown = append(h.linkDown, x.OnLinkDown)
		}
		if x.OnMemberUp != nil {
			h.memberUp = append(h.memberUp, x.OnMemberUp)
		}
		if x.OnMemberDown != nil {
			h.memberDown = append(h.memberDown, x.OnMemberDown)
		}
		if x.OnContext != nil {
			h.context = append(h.context, x.OnContext)
		}
	}
	return h
}

// thread runs fs in order, each given the metadata the one before returned,
// and joins the Done functions they return.
func thread[I any](fs []func(I, Metadata) (Metadata, Done), i I, md Metadata) (Metadata, Done) {
	if len(fs) == 1 { // the common case, which allocates nothing
		return fs[0](i, md)
	}
	var dones []Done
	for _, f := range fs {
		var d Done
		md, d = f(i, md)
		if d != nil {
			dones = append(dones, d)
		}
	}
	return md, joinDone(dones)
}

// joinDone runs dones in reverse order, so the first encloses the others.
func joinDone(dones []Done) Done {
	switch len(dones) {
	case 0:
		return nil
	case 1:
		return dones[0]
	}
	return func(err error) {
		for _, done := range slices.Backward(dones) {
			done(err)
		}
	}
}
