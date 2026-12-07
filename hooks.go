package proc

import (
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
	Call   bool          // the sender waits for a Reply
	Waited time.Duration // how long it waited in the mailbox; 0 for a Down or an Exited
}

// Done ends what a hook started. For a send it runs once the message is
// handed to delivery, with the error Send returns; for a call, once the call
// returns, with its error; for a received message, when the process next
// calls Receive (nil) or exits (nil if normally, else its reason).
type Done func(err error)

// Hooks is the single tap for observability. Embed [NopHooks] and override
// what you need; combine several with [JoinHooks].
//
// Every method is called synchronously on the goroutine doing the work,
// several at once, and never with the node's or a process's lock held (I23),
// so implementations must be cheap and safe for concurrent use. A hook may
// inspect the node ([Node.Info], [Node.Processes], [Node.Process]), but not
// otherwise call back into it: it can run while a peer's link is dispatched
// or torn down, and Stop, Disconnect, or a send, call or watch that dials the
// peer would wait for that to end, and so for the hook.
//
// OnSpawn, OnExit, OnLinkUp, OnLinkDown, OnMemberUp and OnMemberDown each
// run once the change they report shows in the node's snapshots, so one
// taken after the hook began shows that change or a later one (I39).
//
// OnSend and OnReceive return the metadata to use from then on, which is how
// trace context propagates: OnSend may add to what leaves, and what
// OnReceive returns is what the process's own sends inherit while it handles
// the message. Neither may modify md, which may be shared; return a copy to
// change it.
type Hooks interface {
	// OnSpawn runs on the spawning goroutine once the process is
	// registered, which Processes and Process then list, before it runs.
	OnSpawn(Info)
	// OnExit runs on the exiting process's goroutine once its function has
	// returned and it has left the registry, which Processes and Process
	// then no longer list, before its watchers hear of it.
	OnExit(info Info, reason string)
	// OnSend runs on the sender's goroutine for each Send and Call to an
	// address that names a node, before the message goes.
	OnSend(s SendInfo, md Metadata) (Metadata, Done)
	// OnReceive runs on the process's goroutine as Receive takes an item:
	// a message, a call, a Down or an Exited.
	OnReceive(r ReceiveInfo, md Metadata) (Metadata, Done)
	// OnDeadLetter runs when a message could not be delivered: no such
	// process (ReasonNoProc), wrong type (ReasonType), refused by a peer's
	// Policy (ReasonDenied) or a full mailbox (ReasonMailboxFull), or queued
	// on a link that broke before or while writing it (ReasonNoConnection).
	// A message that could not be sent at all is not one: its sender gets
	// the error. body is nil for a message that could not be decoded, or
	// that a peer's Policy refused.
	OnDeadLetter(from, to PID, body proto.Message, reason string)
	// OnLinkUp runs when a session with peer begins: its first link, either
	// way, comes up, once Info has listed it. OnLinkDown runs when the
	// session ends: the peer is declared down, Info lists none of the
	// session's links, and err says why. Each session's OnLinkUp comes before its
	// OnLinkDown, and a link that breaks and comes back while the other way
	// stays up is neither.
	OnLinkUp(peer NodeID)
	OnLinkDown(peer NodeID, err error)
	// OnMemberUp runs when Members comes to list a member, or lists it
	// changed: new, a newer incarnation, or the same with other metadata.
	// OnMemberDown runs when one listed goes: reported down, or replaced by
	// an incarnation that cannot be listed; m is the member as Members had
	// it. Both run on the goroutine reading the Membership,
	// once Members reflects the event, for this node too once it is
	// reported; an event that changes nothing runs neither. m.Metadata is
	// the map Members shares: do not modify it.
	OnMemberUp(m Member)
	OnMemberDown(m Member)
}

// NopHooks implements Hooks with no-ops, for embedding.
type NopHooks struct{}

func (NopHooks) OnSpawn(Info)                                          {}
func (NopHooks) OnExit(Info, string)                                   {}
func (NopHooks) OnSend(_ SendInfo, md Metadata) (Metadata, Done)       { return md, nil }
func (NopHooks) OnReceive(_ ReceiveInfo, md Metadata) (Metadata, Done) { return md, nil }
func (NopHooks) OnDeadLetter(PID, PID, proto.Message, string)          {}
func (NopHooks) OnLinkUp(NodeID)                                       {}
func (NopHooks) OnLinkDown(NodeID, error)                              {}
func (NopHooks) OnMemberUp(Member)                                     {}
func (NopHooks) OnMemberDown(Member)                                   {}

// JoinHooks combines several Hooks into one. Metadata passes through them in
// order, each seeing what the previous returned; Done functions run in
// reverse order, so the first hook's span encloses the others'. Nil entries
// are skipped; JoinHooks of none is nil.
func JoinHooks(hs ...Hooks) Hooks {
	var list joined
	for _, h := range hs {
		if h != nil {
			list = append(list, h)
		}
	}
	switch len(list) {
	case 0:
		return nil
	case 1:
		return list[0]
	}
	return list
}

type joined []Hooks

func (j joined) OnSpawn(i Info) {
	for _, h := range j {
		h.OnSpawn(i)
	}
}

func (j joined) OnExit(i Info, reason string) {
	for _, h := range j {
		h.OnExit(i, reason)
	}
}

func (j joined) OnSend(s SendInfo, md Metadata) (Metadata, Done) {
	var dones []Done
	for _, h := range j {
		var d Done
		md, d = h.OnSend(s, md)
		if d != nil {
			dones = append(dones, d)
		}
	}
	return md, joinDone(dones)
}

func (j joined) OnReceive(r ReceiveInfo, md Metadata) (Metadata, Done) {
	var dones []Done
	for _, h := range j {
		var d Done
		md, d = h.OnReceive(r, md)
		if d != nil {
			dones = append(dones, d)
		}
	}
	return md, joinDone(dones)
}

func (j joined) OnDeadLetter(from, to PID, body proto.Message, reason string) {
	for _, h := range j {
		h.OnDeadLetter(from, to, body, reason)
	}
}

func (j joined) OnLinkUp(peer NodeID) {
	for _, h := range j {
		h.OnLinkUp(peer)
	}
}

func (j joined) OnLinkDown(peer NodeID, err error) {
	for _, h := range j {
		h.OnLinkDown(peer, err)
	}
}

func (j joined) OnMemberUp(m Member) {
	for _, h := range j {
		h.OnMemberUp(m)
	}
}

func (j joined) OnMemberDown(m Member) {
	for _, h := range j {
		h.OnMemberDown(m)
	}
}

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
