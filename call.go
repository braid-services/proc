package proc

import (
	"cmp"
	"context"
	"errors"
	"maps"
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
// waits on, nil for a peer's.
type answerTo struct {
	ch  chan<- callResult
	via *inLink // the inbound link a peer's call came by
}

// Reply answers the message if it is a call ([Msg.IsCall]), and returns
// [ErrNotCall] if not. m holds all a reply needs, so it can be kept, or
// handed to another goroutine or process, and answered from there. Reply
// returns once the answer is queued; to a caller on a node with no link from
// this one yet, it first waits for the dial ([Config.DialTimeout]), unless
// dials to it are failing ([Config.DialBackoff]).
//
// A call is answered once. A Reply that finds it answered already is dropped
// and returns nil: answered by an earlier Reply, by the exit of the process
// that received m (ErrNoProc), or, for a caller of this node, by Stop
// (ErrNodeStopped). If formatting the error or encoding the answer panics
// or calls runtime.Goexit, the caller gets ErrNoProc.
//
// The Reply that answers returns what became of the answer; the caller gets
// one either way:
//   - [ErrTooLarge], or an error of its own, if a reply to a peer's caller
//     is larger than [Config.MaxMessageSize] or does not encode: the caller
//     gets that error instead;
//   - the routing error if the answer cannot go to the caller's node: a
//     [*LinkError] also cuts the link the call came by, which fails the
//     caller with [ErrNoConnection].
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
	// Formatting the error or encoding the body may panic or call Goexit.
	answered := false
	defer func() {
		if !answered {
			t.n.refuseCall(c.from, c.ref, a, procv1.Status_STATUS_NOPROC)
		}
	}()
	status, text := procv1.Status_STATUS_OK, ""
	if err != nil {
		status, text = procv1.Status_STATUS_ERROR, err.Error()
	}
	err = t.n.reply(c.from, c.ref, a, resp, status, text, false)
	answered = true
	return err
}

// madeCall is a call a process waits on. It has the name of the request's
// type, not the request, which is the caller's again once the call returns.
type madeCall struct {
	to           PID
	name, typ    string
	at           int64 // by sinceStart
	older, newer *madeCall
}

// madeCalls lists them, oldest first. One of many ends in no more time than
// one alone.
type madeCalls struct {
	oldest, newest *madeCall
	len            int
}

// callBegins lists a call by p, until callEnds.
func (p *proc) callBegins(to dest, req proto.Message) *madeCall {
	c, _ := p.n.made.Get().(*madeCall)
	if c == nil {
		c = &madeCall{}
	}
	c.to, c.name, c.typ = to.pid, to.name, typeName(req)
	p.mu.Lock()
	defer p.mu.Unlock()
	c.at = p.sinceStart() // under mu, so that the oldest comes first
	l := &p.calls
	c.older = l.newest
	if l.newest != nil {
		l.newest.newer = c
	} else {
		l.oldest = c
	}
	l.newest = c
	l.len++
	return c
}

func (p *proc) callEnds(c *madeCall) {
	p.mu.Lock()
	l := &p.calls
	if c.older != nil {
		c.older.newer = c.newer
	} else {
		l.oldest = c.newer
	}
	if c.newer != nil {
		c.newer.older = c.older
	} else {
		l.newest = c.older
	}
	l.len--
	p.mu.Unlock()
	*c = madeCall{}
	p.n.made.Put(c)
}

// doCall waits for the answer and checks its type before Done sees the result.
func (n *Node) doCall[R proto.Message](ctx context.Context, from PID, caller *proc, to dest, req proto.Message, md Metadata) (r R, err error) {
	to = n.resolveDest(to)
	pid, name := to.pid, to.name
	if pid.Node == "" {
		return r, noNode(pid, name)
	}
	md, done := n.hookSend(from, caller, pid, name, req, md, true)
	if done != nil {
		defer func() { done(err) }()
	}
	if err := ctx.Err(); err != nil {
		return r, err // sends nothing: a ctx error from a call is otherwise ambiguous
	}
	if caller != nil {
		caller.sent.Add(1)
		defer caller.callEnds(caller.callBegins(to, req))
	}
	var res callResult
	if pid.Node == n.id.Name {
		res = n.callLocal(ctx, from, pid, name, req, md)
	} else {
		res = n.callRemote(ctx, from, pid, name, req, md)
	}
	if res.err != nil {
		return r, res.err
	}
	r, ok := res.body.(R)
	if !ok {
		return r, ErrType
	}
	return r, nil
}

// callLocal calls a process of this node. Its caller waits on a channel of
// its own, which the call leaves in the process's open calls when it is
// queued, and whoever takes it from there answers it: the process's Reply,
// its exit, or Stop, if the process outlives it. deliver answers a call it
// cannot queue. No one else can, so nothing needs to find the call by its
// ref, and the caller waits on nothing else but its ctx.
func (n *Node) callLocal(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata) callResult {
	ch, _ := n.replies.Get().(chan callResult)
	if ch == nil {
		ch = make(chan callResult, 1)
	}
	it := item{from: from, body: req, md: md, ref: n.nextRef.Add(1)}
	if d, ok := ctx.Deadline(); ok {
		it.deadline = unixNanos(d)
	}
	n.deliver(to, name, it, ch, nil)
	r, answered := await(ctx, ch)
	if answered {
		n.replies.Put(ch) // its one holder has answered (see answer): nothing sends on it again
	}
	return r
}

// await is the answer on ch, or ctx's error if ctx ends first: then answered
// is unset, and the answer may still come.
func await(ctx context.Context, ch <-chan callResult) (r callResult, answered bool) {
	done := ctx.Done()
	if done == nil { // a ctx that never ends: one channel to wait on
		return <-ch, true
	}
	select {
	case r = <-ch:
		return r, true
	case <-done:
		return callResult{err: ctx.Err()}, false
	}
}

// callRemote calls a process of a peer, which answers by ref: the call
// waits in n.pending. It goes there only once the link it goes on is known:
// a session with the peer that ends while it waits for a dial is not one it
// went on, so its end does not fail it.
func (n *Node) callRemote(ctx context.Context, from, to PID, name string, req proto.Message, md Metadata) callResult {
	ref := n.nextRef.Add(1)
	env := wire(procv1.Kind_KIND_CALL, from, to, name)
	env.Ref, env.Metadata = ref, maps.Clone(md) // the frame's own (I33)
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
		if targetGone(err) {
			n.deadLetter(from, to, req, ReasonNoProc) // as its node would find it
		}
		return callResult{err: err}
	}
	var r callResult
	r, answered = await(ctx, pc.ch)
	return r
}

// reply answers a call: a caller of this node on a.ch, the channel it waits
// on, one of a peer's by ref. dispatching is set when the answer comes from
// dispatch, on the link the call arrived by; see routeOrCut.
func (n *Node) reply(to PID, ref uint64, a answerTo, body proto.Message, status procv1.Status, errText string, dispatching bool) error {
	if to.Node == n.id.Name {
		answer(a.ch, outcome(body, status, errText))
		return nil
	}
	// An answer that cannot be carried, one that does not encode or is too
	// large, is answered as that error: its caller must not wait for ever,
	// and the link must not carry what its peer would refuse.
	env, failed := n.replyEnv(to.Incarnation, ref, body, status, errText)
	if failed != nil {
		status, errText = procv1.Status_STATUS_ERROR, failed.Error()
		if errors.Is(failed, ErrTooLarge) {
			errText = ErrTooLarge.Error() // what the caller's errors.Is matches
		}
		env, _ = n.replyEnv(to.Incarnation, ref, nil, status, errText) // with no body it fits: its reason is cut (see wireText)
	}
	return cmp.Or(n.routeOrCut(to.Node, env, a.via, dispatching), failed)
}

// refuseCall answers with status alone, without waiting for a dial (see routeOrCut).
func (n *Node) refuseCall(to PID, ref uint64, a answerTo, status procv1.Status) {
	_ = n.reply(to, ref, a, nil, status, "", true)
}

// replyEnv is the envelope of a reply to a call by a process of a peer of
// incarnation, with no body if body is nil, and why it cannot be sent as it
// is, if it cannot. It names neither process: the peer finds its call by ref.
func (n *Node) replyEnv(incarnation, ref uint64, body proto.Message, status procv1.Status, errText string) (*outEnv, error) {
	env := &outEnv{incarnation: incarnation, Envelope: procv1.Envelope{
		Kind: procv1.Kind_KIND_REPLY, Ref: ref, Status: status, Reason: wireText(errText),
	}}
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
// process has exited or, with full set, its mailbox is full. Quiet, the
// caller owes the process a signal (wakes).
func (p *proc) queueCall(it item, reply chan<- callResult, quiet bool) (ok, full bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// The exit sets exited, under p.mu, before it closes the mailbox: a call
	// queued here is in the open calls the exit answers.
	if !p.exited {
		ok, full = p.offer(it, quiet)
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
	var failed []chan<- callResult
	p.mu.Lock()
	for c, a := range p.open {
		if a.ch != nil { // a peer's caller hears of it from its link
			failed = append(failed, a.ch)
			delete(p.open, c)
		}
	}
	p.mu.Unlock()
	for _, ch := range failed {
		answer(ch, callResult{err: err})
	}
}
