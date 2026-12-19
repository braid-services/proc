package proc

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
)

// item is what sits in a mailbox: a message, a call, a Down or an Exited.
type item struct {
	from   PID
	body   proto.Message // nil for a Down or an Exited
	down   *Down
	exited *Exited
	md     Metadata
	ref    uint64 // call ref; 0 for a plain message
	_      int64  // pads an item to 104 bytes: at 96, local delivery is slower (DESIGN)
	// deadline is when a call's caller stops waiting for the reply, in unix
	// nanos; 0 for a caller with no deadline, and for a plain message.
	deadline int64
	// via is the inbound link a peer's call came by, which its answer cuts
	// if it cannot go back (see routeOrCut).
	via *inLink
}

// inspectReq is an Inspect waiting on a process: its answer comes on ch,
// which has room for it, and which is closed with none if the inspect
// function does not return.
type inspectReq struct {
	ch chan map[string]string
}

// Msg is what Receive returns: a message (Body), a Down or an Exited, one
// of them only. It is a value, which any goroutine may keep and use.
type Msg[M proto.Message] struct {
	// From is the sender, the node's own PID for a send from outside any
	// process, or the process a Down or an Exited is about.
	From     PID
	Body     M        // the message or the call's request; zero for a Down or an Exited
	Down     *Down    // set for a monitor's Down
	Exited   *Exited  // set for a linked process's exit, when the process traps exits
	Metadata Metadata // what the sender's message carried, as Hooks.OnReceive returned it
	ref      uint64
	taker    *proc // for a call: the process that took it, which holds it until it is answered
	deadline int64 // unix nanos: when the caller stops waiting; 0 for none
	n        *Node // the node that delivered it, whose OnContext hooks Context runs
}

// IsCall reports whether the sender waits for a Reply.
func (m Msg[M]) IsCall() bool { return m.ref != 0 }

// Context returns a context for code run on behalf of the message: it
// carries the message's metadata, for a send, a call, or any code taking a
// ctx, and its sender ([Sender]), and for a call whose caller's context had
// a deadline it ends then, when nobody waits for the reply any more, unless
// parent ends first: its Deadline is the caller's for a parent with none. A
// remote call carries the time its caller had left, so its deadline counts
// from when it reached this node, a little after the caller's own; clocks
// need not agree. The node's [Hooks.OnContext] hooks have their turn before
// the deadline is set. Call cancel once that code is done, as with
// context.WithDeadline.
func (m Msg[M]) Context(parent context.Context) (context.Context, context.CancelFunc) {
	var ctx context.Context = &msgContext{Context: parent, from: m.From, md: over(parent, m.Metadata)}
	if m.n != nil {
		for _, f := range m.n.hooks.context {
			ctx = f(ctx, m.Metadata)
		}
	}
	if m.deadline != 0 {
		return context.WithDeadline(ctx, time.Unix(0, m.deadline))
	}
	return ctx, noCancel
}

// noCancel is the CancelFunc of a context with nothing to cancel.
func noCancel() {}

// msgContext is a message's context: its sender, and its metadata over
// parent's, in one value.
type msgContext struct {
	context.Context
	from PID
	md   Metadata // nil: parent's
}

func (c *msgContext) Value(key any) any {
	switch key.(type) {
	case senderKey:
		return c.from
	case mdKey:
		if c.md != nil {
			return c.md
		}
	}
	return c.Context.Value(key)
}

// over is md merged over the metadata parent carries, as WithMetadata
// merges it; nil when md is empty.
func over(parent context.Context, md Metadata) Metadata {
	if len(md) == 0 {
		return nil
	}
	if old := MetadataFrom(parent); len(old) > 0 {
		merged := maps.Clone(old)
		maps.Copy(merged, md)
		return merged
	}
	return md
}

// Sender returns the sender of the message ctx was made for by
// [Msg.Context], or of the one it derives from: Msg.From, the node's own
// PID for a send from outside any process. It is the zero PID for a context
// of no message.
func Sender(ctx context.Context) PID {
	pid, _ := ctx.Value(senderKey{}).(PID)
	return pid
}

// Receive blocks until a message, a Down or an Exited arrives, or the process
// is told to exit. The error is then context.Canceled (node stop) or an
// *ExitError: after Exit, or the exit of a process it is linked to. It comes
// before anything queued, once: a process that returns it leaves its mail
// unhandled, as dead letters, and one that calls Receive again takes the mail,
// what arrives meanwhile included, then gets the error each time there is
// none. Between two items it runs the WithInspect function for a Node.Inspect
// waiting on it. Call it only from the process's own goroutine.
func (p *Process[M]) Receive() (Msg[M], error) {
	it, err := p.receive(p.ctx)
	return toMsg[M](p.proc, it), err
}

// ReceiveTimeout is Receive with a deadline; context.DeadlineExceeded on
// timeout. Like Receive's, its error may be the exit's, with mail still
// queued. Call it only from the process's own goroutine.
func (p *Process[M]) ReceiveTimeout(d time.Duration) (Msg[M], error) {
	ctx, cancel := context.WithTimeout(p.ctx, d)
	defer cancel()
	it, err := p.receive(ctx)
	return toMsg[M](p.proc, it), err
}

// TrimMailbox reports whether the mailbox was empty and, if so, releases
// its buffers. Call it only from the process's own goroutine, after an
// exceptional burst. The next delivery will have to allocate again.
func (p *Process[M]) TrimMailbox() bool { return p.mbox.trim() }

func toMsg[M proto.Message](taker *proc, it item) Msg[M] {
	m := Msg[M]{From: it.from, Down: it.down, Exited: it.exited, Metadata: it.md, ref: it.ref, deadline: it.deadline, n: taker.n}
	if it.ref != 0 {
		m.taker = taker
	}
	if it.body != nil {
		m.Body, _ = it.body.(M) // accept() checked this on delivery
	}
	return m
}

// push queues it past the mailbox's limit, unless the process has exited.
func (p *proc) push(it item) { p.mbox.push(it) }

// offer queues a message within the mailbox's limit: full is set when the
// limit refused it, ok is unset when either the limit or the exit did.
// Quiet, the caller owes the process a signal (wakes).
func (p *proc) offer(it item, quiet bool) (ok, full bool) {
	return p.mbox.offer(it, p.limit, quiet)
}

// outgoing is the metadata a send from this process carries: md over what
// the process inherited from the message it is handling.
func (p *proc) outgoing(md Metadata) Metadata {
	cur := p.current.Load()
	switch {
	case cur == nil:
		return md
	case len(md) == 0:
		return *cur
	}
	merged := maps.Clone(*cur)
	maps.Copy(merged, md)
	return merged
}

// endHandling closes what OnReceive started for the previous message and
// drops what sends inherited from it.
func (p *proc) endHandling(err error) {
	// Stored only when set: a store per receive takes the cache line senders read.
	if p.current.Load() != nil {
		p.current.Store(nil)
	}
	if p.handling != nil {
		d := p.handling
		p.handling = nil
		d(err)
	}
}

// receive serves inspect requests between messages, then blocks for the
// next item. An exit due is reported ahead of any, by the wait's own check
// of the ctx. A wait is the only time not busy, and the only time idle. It
// waits on the mailbox's signal alone, which whatever ends p.ctx sends (end,
// Stop), as Inspect does once it has asked; only a ctx of its own, as
// ReceiveTimeout's, is waited on beside it.
func (p *proc) receive(ctx context.Context) (item, error) {
	p.endHandling(nil)
	p.serveAsks(false)
	if p.exit.Load() != exitDue {
		// The next item; next passes over a Down Demonitor took back.
		it, ok := p.mbox.tryPop()
		batch := p.mbox.tookBatch() // false after a failed pop
		if it.down != nil && !p.takeDue(it.down.Ref) {
			var more bool
			it, ok, more = p.next()
			batch = batch || more
		}
		if ok {
			if batch {
				now := p.sinceStart()
				p.busySince.Store(now)
				p.batchTaken(now)
			}
			return p.took(it), nil
		}
	}
	var done <-chan struct{}
	if ctx != p.ctx {
		done = ctx.Done()
	}
	p.pause()
	for {
		// Checked before each wait: a signal is spent on one wake, and a
		// Receive after its ctx ended must not wait for another.
		if ctx.Err() != nil {
			if p.exit.Load() == exitDue {
				<-p.ctx.Done() // about to end: a timeout would say the mailbox is empty
			}
			p.woke()
			if p.ctx.Err() != nil { // the exit wins over a timeout
				p.exit.Store(exitReported)
				return item{}, context.Cause(p.ctx)
			}
			return item{}, context.Cause(ctx)
		}
		if done == nil {
			<-p.mbox.notify
		} else {
			select {
			case <-p.mbox.notify:
			case <-done:
			}
		}
		p.serveAsks(true)
		if p.exit.Load() == exitDue {
			continue // the ctx has ended, or its signal is to come
		}
		if it, ok, _ := p.next(); ok {
			p.batchTaken(p.woke()) // what a wait ends on begins a batch
			return p.took(it), nil
		}
	}
}

// next takes the next item, passing over the Downs Demonitor took back, and
// reports whether any of what it took began a batch.
func (p *proc) next() (it item, ok, batch bool) {
	for {
		it, ok = p.mbox.tryPop()
		batch = batch || p.mbox.tookBatch()           // false after a failed pop
		if it.down == nil || p.takeDue(it.down.Ref) { // a failed pop's item has none
			return it, ok, batch
		}
	}
}

func (p *proc) took(it item) item {
	if it.down != nil {
		p.mbox.keepHeld()
	}
	if it.body != nil {
		// Only a change of type allocates; a stream of one type does not.
		if name := typeName(it.body); p.lastMsg.Load() == nil || *p.lastMsg.Load() != name {
			p.lastMsg.Store(new(name))
		}
	}
	if len(p.n.hooks.receive) != 0 {
		r := ReceiveInfo{PID: p.pid, Label: p.label, From: it.from, Body: it.body, Down: it.down, Exited: it.exited, Call: it.ref != 0}
		if it.body != nil {
			r.Waited = p.waited
		}
		it.md, p.handling = thread(p.n.hooks.receive, r, it.md)
	}
	if len(it.md) > 0 {
		p.current.Store(new(it.md)) // not &it.md: that would move every item to the heap
	}
	return it
}

func (p *proc) serveInspect(r *inspectReq) {
	// Closed however this ends: if p.inspect panics, nothing is sent, the
	// process exits, and the closed channel tells inspectNow not to wait.
	defer close(r.ch)
	var m map[string]string
	if p.inspect != nil {
		m = maps.Clone(p.inspect()) // here, on the process's goroutine: the caller's own (I41)
	}
	r.ch <- m
}

// serveWaiting serves r inside a wait, which an inspect function that
// panics or exits its goroutine ends.
func (p *proc) serveWaiting(r *inspectReq) {
	served := false
	defer func() {
		if !served {
			p.woke()
		}
	}()
	p.serveInspect(r)
	served = true
}

// inspectNow asks the process to run its inspect function between two items,
// and waits for the answer. A request is taken back if ctx ends, or the
// process does, before the process takes it; once taken, its answer comes,
// unless ctx ends first.
func (p *proc) inspectNow(ctx context.Context) (map[string]string, error) {
	r := &inspectReq{ch: make(chan map[string]string, 1)}
	p.ask(r)
	return p.awaitInspect(ctx, r)
}

// awaitInspect waits for the answer to r, which p was asked, as inspectNow
// says.
func (p *proc) awaitInspect(ctx context.Context, r *inspectReq) (map[string]string, error) {
	ended := p.ctx.Done()
	for {
		select {
		case m, ok := <-r.ch:
			return p.inspected(m, ok)
		case <-ctx.Done():
			if !p.unask(r) {
				select {
				case m, ok := <-r.ch: // answered as ctx ended
					return p.inspected(m, ok)
				default:
				}
			}
			if _, busyFor, waiting := p.busyTimes(); !waiting {
				return nil, fmt.Errorf("proc: inspect %s: busy for %s: %w", p.pid, busyFor.Round(time.Millisecond), ctx.Err())
			}
			return nil, fmt.Errorf("proc: inspect %s: %w", p.pid, ctx.Err())
		case <-ended:
			if p.unask(r) {
				return nil, ErrNoProc
			}
			ended = nil // taken: its answer comes, or ctx ends the wait
		}
	}
}

// inspected is an Inspect's answer: m, or none if the inspect function
// panicked, which closed its channel.
func (p *proc) inspected(m map[string]string, ok bool) (map[string]string, error) {
	if !ok {
		return nil, fmt.Errorf("proc: inspect %s: inspect function panicked: %w", p.pid, ErrNoProc)
	}
	return m, nil
}

// ask queues r for the process to serve, and wakes it. One that has exited
// never takes r: its ctx has ended, which has inspectNow take r back.
func (p *proc) ask(r *inspectReq) {
	p.mu.Lock()
	p.asks = append(p.asks, r)
	p.asked.Add(1)
	p.mu.Unlock()
	p.mbox.signal()
}

// unask takes r back unless the process has taken it.
func (p *proc) unask(r *inspectReq) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	i := slices.Index(p.asks, r)
	if i < 0 {
		return false
	}
	p.asks = slices.Delete(p.asks, i, i+1)
	p.asked.Add(-1)
	return true
}

// serveAsks serves the Inspects waiting as it starts, inside a wait if
// waiting is set. One asked meanwhile is served at the next wake, which its
// signal makes, after the next message if one is queued: a stream of them
// never keeps the process from its mailbox.
func (p *proc) serveAsks(waiting bool) {
	for range p.asked.Load() {
		r := p.nextAsk()
		if r == nil {
			return // taken back since
		}
		if waiting {
			p.serveWaiting(r)
		} else {
			p.serveInspect(r)
		}
	}
}

// nextAsk takes the oldest Inspect waiting, nil if none. Process only.
func (p *proc) nextAsk() *inspectReq {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.asks) == 0 {
		return nil
	}
	r := p.asks[0]
	p.asks[0] = nil
	if len(p.asks) == 1 {
		p.asks = p.asks[:0] // reuse the slot for the next lone Inspect
	} else {
		p.asks = p.asks[1:]
	}
	p.asked.Add(-1)
	return r
}

// stateNow is where the process is, with calls calls it made in flight:
// waiting on a reply if there are any, unless it is exiting, else where its
// own goroutine is: idle while it waits in receive (see pause).
func (p *proc) stateNow(calls int) State {
	switch {
	case p.exiting.Load():
		return StateExiting
	case calls > 0:
		return StateWaitingReply
	case p.busy.Load() < 0:
		return StateIdle
	}
	return StateRunning
}

// sinceStart is the clock busy is kept by.
func (p *proc) sinceStart() int64 { return int64(time.Since(p.started)) }

// pause ends a busy stretch, as the outermost wait in receive starts.
func (p *proc) pause() {
	if p.waits++; p.waits == 1 {
		p.busy.Store(-1 - (p.sinceStart() - p.busy.Load()))
	}
}

// woke begins one, as the outermost wait ends, however it ends, and
// returns the time it ended by sinceStart.
func (p *proc) woke() int64 {
	now := p.sinceStart()
	if p.waits--; p.waits == 0 {
		p.busySince.Store(now)
		p.busy.Store(now - (-1 - p.busy.Load()))
	}
	return now
}

// batchTaken notes that the process took the first item of a batch at now,
// by sinceStart: each message of the batch waited as long as its first
// item had (OnReceive's Waited).
func (p *proc) batchTaken(now int64) { p.waited = p.mbox.batchWait(now) }

// busyTimes is the time the process has not spent waiting in Receive, the
// time since its last wait ended or it took a batch, and whether it is
// waiting now; read again while a pause or wake lands between, a few times.
func (p *proc) busyTimes() (total, current time.Duration, waiting bool) {
	for range 3 {
		m := p.busy.Load()
		if m < 0 {
			return time.Duration(-1 - m), 0, true
		}
		since := p.busySince.Load()
		now := p.sinceStart()
		total, current = time.Duration(now-m), time.Duration(now-since)
		if p.busy.Load() == m && p.busySince.Load() == since { //nomutant:conditionals-negation only a pause or wake between the reads tells it apart
			break
		}
	}
	return total, current, false
}
