package proc

import (
	"cmp"
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

type pendingCall struct {
	node string
	// ch has room for the one answer. Whoever answers first removes the call
	// from n.pending, under n.pendingMu, so no one else can: takePending,
	// nodeDown, Stop.
	ch chan callResult
}

// takePending removes and returns the call waiting on ref, or nil: the
// caller that gets it answers it.
func (n *Node) takePending(ref uint64) *pendingCall {
	n.pendingMu.Lock()
	defer n.pendingMu.Unlock()
	pc := n.pending[ref]
	delete(n.pending, ref)
	return pc
}

// deliverReply answers a call this node made to peer: only a call that
// went to peer is its to answer, and one whose caller gave up is no one's.
func (n *Node) deliverReply(peer string, ref uint64, body proto.Message, status procv1.Status, errText string) {
	n.pendingMu.Lock()
	pc := n.pending[ref]
	if pc == nil || pc.node != peer {
		n.pendingMu.Unlock()
		return
	}
	delete(n.pending, ref)
	n.pendingMu.Unlock()
	pc.ch <- outcome(body, status, errText)
}

type callResult struct {
	body proto.Message
	err  error
}

// outcome is what a caller gets for an answer with status.
func outcome(body proto.Message, status procv1.Status, errText string) callResult {
	switch status {
	case procv1.Status_STATUS_OK:
		return callResult{body: body}
	case procv1.Status_STATUS_NOPROC:
		return callResult{err: ErrNoProc}
	case procv1.Status_STATUS_TYPE:
		return callResult{err: ErrType}
	case procv1.Status_STATUS_MAILBOX_FULL:
		return callResult{err: ErrMailboxFull}
	default:
		return callResult{body: body, err: &RemoteError{Msg: errText}}
	}
}

type openCall struct {
	from PID
	ref  uint64
}

// answerTo is how an open call is answered: ch is what a caller of this node
// waits on, nil for a peer's; watched is the process its caller's watch was
// placed on, if it was (see WatchedBy), which the answer names.
type answerTo struct {
	ch      chan<- callResult
	watched PID
	via     *inLink // the inbound link a peer's call came by
}

// Reply answers the message, if IsCall is true, and is ErrNotCall if not.
// The message holds all it takes, so a reply can wait: m can be kept, or
// handed to another goroutine or process, and answered from there. It
// returns once the answer is queued, which, for a caller on a node with no
// link from this one yet, waits for the dial, up to Config.DialTimeout,
// unless dials to it are failing (Config.DialBackoff). A call is answered
// once, by the Reply that takes it. A Reply that finds it answered already,
// by an earlier Reply, by the exit of the process that received m
// (ErrNoProc), or, for a caller of this node, by Stop (ErrNodeStopped),
// is dropped and returns nil. An error answer takes back the watch the
// caller asked for, if it was placed (see WatchedBy).
//
// The error of the Reply that takes the call says what became of its
// answer, which is given either way: a reply to a peer's caller that does
// not encode, or is larger than Config.MaxMessageSize (ErrTooLarge),
// reaches the caller as that error instead, and a reply that cannot be
// routed cuts the link the call came by, failing the caller with
// ErrNoConnection.
func (m Msg[M]) Reply(resp proto.Message, err error) error {
	if m.ref == 0 {
		return ErrNotCall
	}
	// The call belongs to the process that received it, whoever answers:
	// whoever takes it from that process's open calls answers it, from that
	// process's node, the way the call came in.
	t, c := m.taker, openCall{m.From, m.ref}
	t.mu.Lock()
	a, open := t.open[c]
	delete(t.open, c)
	t.mu.Unlock()
	if !open {
		return nil // answered already: by a Reply, the process's exit, or Stop
	}
	if err != nil {
		return t.n.reply(t.pid, m.From, m.ref, a, resp, procv1.Status_STATUS_ERROR, err.Error(), false)
	}
	return t.n.reply(t.pid, m.From, m.ref, a, resp, procv1.Status_STATUS_OK, "", false)
}

// doCall calls to and waits for the answer. watch, unless 0, is the ref the
// call goes by, and asks the callee to place its caller's watch under (see
// WatchedBy); await then records the watch, and reports false if the caller
// has exited: it runs once the call's way is known, just before it leaves.
func (n *Node) doCall(ctx context.Context, from PID, caller *proc, to dest, req proto.Message, md Metadata, watch uint64, await func() bool) (r callResult) {
	to = n.resolveDest(to)
	pid, name := to.pid, to.name
	md, done := n.hookSend(from, caller, pid, name, req, md, true)
	if done != nil {
		defer func() { done(r.err) }()
	}
	if err := ctx.Err(); err != nil {
		return callResult{err: err} // sends nothing: a ctx error from a call is otherwise ambiguous
	}
	if caller != nil {
		caller.sent.Add(1)
		caller.callsInFlight.Add(1)
		caller.setState(StateWaitingReply)
		defer func() { caller.callsInFlight.Add(-1); caller.setState(StateRunning) }()
	}
	if pid.Node == n.id.Name {
		if await != nil && !await() {
			return callResult{err: ErrNoProc}
		}
		return n.callLocal(ctx, from, pid, name, req, md, watch)
	}
	return n.callRemote(ctx, from, pid, name, req, md, watch, await)
}

// callRef is the ref a call goes by: watch, the ref of the watch it asks for,
// or a new one.
func (n *Node) callRef(watch uint64) uint64 {
	if watch != 0 {
		return watch
	}
	return n.nextRef.Add(1)
}

// callLocal calls a process of this node. Its caller waits on a channel of
// its own, which the call leaves in the process's open calls when it is
// queued, and whoever takes it from there answers it: the process's Reply,
// its exit, or Stop, if the process outlives it. deliver answers a call it
// cannot queue. No one else can, so nothing needs to find the call by its
// ref, and the caller waits on nothing else but its ctx.
func (n *Node) callLocal(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata, watch uint64) callResult {
	ch := make(chan callResult, 1)
	it := item{from: from, body: req, md: md, ref: n.callRef(watch), watch: watch != 0}
	if d, ok := ctx.Deadline(); ok {
		it.deadline = unixNanos(d)
	}
	n.deliver(to, name, it, ch)
	select {
	case r := <-ch:
		return r
	case <-ctx.Done():
		return callResult{err: ctx.Err()}
	}
}

// callRemote calls a process of a peer, which answers by ref: the call
// waits in n.pending. It goes there, and its watch is recorded (await), only
// once the link it goes on is known: a session with the peer that ends while
// it waits for a dial is not one it went on, so its end does not fail it.
func (n *Node) callRemote(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata, watch uint64, await func() bool) callResult {
	ref := n.callRef(watch)
	env := wire(procv1.Kind_KIND_CALL, from, to, name)
	env.Ref, env.Metadata, env.Watch = ref, md, watch != 0
	if err := n.encode(env, req); err != nil {
		return callResult{err: err}
	}
	l, err := n.getOut(ctx, to.Node)
	if err != nil {
		return callResult{err: err}
	}
	if d, ok := ctx.Deadline(); ok {
		// Time left once the link is there, rather than the deadline, so
		// that the peer's clock need not agree with this one's; at least
		// 1ns, which still says "a deadline", for one that has just passed.
		env.TimeoutNanos = max(int64(time.Until(d)), 1)
	}
	if await != nil && !await() {
		return callResult{err: ErrNoProc}
	}
	pc := &pendingCall{node: to.Node, ch: make(chan callResult, 1)}
	n.pendingMu.Lock()
	n.pending[ref] = pc
	n.pendingMu.Unlock()
	// Whatever answers the call removes it from pending first (see
	// pendingCall), so only a call that ends unanswered does it here, and
	// takes pendingMu again: a route error, ctx, or a panic on the way.
	answered := false
	defer func() {
		if !answered {
			n.pendingMu.Lock()
			delete(n.pending, ref)
			n.pendingMu.Unlock()
		}
	}()
	if err := l.send(env); err != nil {
		return callResult{err: err}
	}
	select {
	case r := <-pc.ch:
		answered = true
		return r
	case <-ctx.Done():
		return callResult{err: ctx.Err()}
	}
}

// reply answers a call: a caller of this node on a.ch, the channel it waits
// on, one of a peer's by ref. Only an answer that is not an error brings the
// watch placed for the caller, a.watched; another takes it back. dispatching
// is set when the answer comes from dispatch, on the link the call arrived by;
// see routeOrCut.
func (n *Node) reply(from, to PID, ref uint64, a answerTo, body proto.Message, status procv1.Status, errText string, dispatching bool) error {
	remote := to.Node != n.id.Name
	var env *procv1.Envelope
	var failed error
	if remote {
		// An answer that cannot be carried, one that does not encode or is
		// too large, is answered as that error: its caller must not wait
		// for ever, and the link must not carry what its peer would refuse.
		if env, failed = n.replyEnv(from, to, ref, body, status, errText); failed != nil {
			status, errText = procv1.Status_STATUS_ERROR, failed.Error()
			if errors.Is(failed, ErrTooLarge) {
				errText = ErrTooLarge.Error() // what the caller's errors.Is matches
			}
			env, _ = n.replyEnv(from, to, ref, nil, status, errText) // with no body it fits: its reason is cut to maxText
		}
	}
	if status != procv1.Status_STATUS_OK {
		n.unwatch(openCall{to, ref}, a.watched)
		a.watched = PID{}
	}
	if !remote {
		n.noteWatched(to, ref, a.watched)
		answer(a.ch, outcome(body, status, errText))
		return nil
	}
	env.WatchedId = a.watched.ID
	return cmp.Or(n.routeOrCut(to.Node, env, a.via, dispatching), failed)
}

// replyEnv is the envelope of a reply to a caller of a peer, with no body if
// body is nil, and why it cannot be sent as it is, if it cannot. It carries
// from's incarnation alone, which the peer puts in the watched PID.
func (n *Node) replyEnv(from, to PID, ref uint64, body proto.Message, status procv1.Status, errText string) (*procv1.Envelope, error) {
	env := &procv1.Envelope{
		Kind:            procv1.Kind_KIND_REPLY,
		FromIncarnation: from.Incarnation,
		ToIncarnation:   to.Incarnation, ToId: to.ID,
		Ref: ref, Status: status, Reason: wireText(errText),
	}
	return env, n.encode(env, body)
}

// answer answers a call of this node's on the channel its caller waits on.
// Only the call's one holder answers it (see callLocal), so the send never
// finds the channel full; were it to, a blocked send would hang an exit or
// a Stop.
func answer(ch chan<- callResult, r callResult) {
	select {
	case ch <- r:
	default:
	}
}

// failCall ends a pending call with err, unless it has ended already.
func (n *Node) failCall(ref uint64, err error) {
	if pc := n.takePending(ref); pc != nil {
		pc.ch <- callResult{err: err}
	}
}

// queueCall queues a call, within the mailbox's limit, which from then on is
// in open, the process's to answer: by Reply, which takes it from there, by
// its exit, or by Stop, if the process outlives it. reply is what a caller
// of this node waits on. It reports ok unset, and the caller answers, if the
// process has exited or, with full set, its mailbox is full.
func (p *proc) queueCall(it item, reply chan<- callResult) (ok, full bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// The exit sets exited, under p.mu, before it closes the mailbox: a call
	// queued here is in the open calls the exit answers.
	if !p.exited {
		ok, full = p.offer(it)
	}
	if !ok {
		return false, full
	}
	if p.open == nil {
		p.open = map[openCall]answerTo{}
	}
	p.open[openCall{it.from, it.ref}] = answerTo{ch: reply, via: it.via}
	return true, false
}

// failLocalCalls answers the open calls of this node's callers with err, for
// Stop, when the process outlives it. A later Reply finds them gone.
func (p *proc) failLocalCalls(err error) {
	failed := map[openCall]answerTo{}
	p.mu.Lock()
	for c, a := range p.open {
		if a.ch != nil { // a peer's caller hears of it from its link
			failed[c] = a
			delete(p.open, c)
		}
	}
	p.mu.Unlock()
	for c, a := range failed {
		p.n.unwatch(c, a.watched)
		answer(a.ch, callResult{err: err})
	}
}
