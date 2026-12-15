package proc

import (
	"sync"
	"sync/atomic"
	"time"
)

// mailbox is a process's queue, multi-producer and single-consumer. It is
// unbounded, as Erlang's is: a send never blocks, which rules out
// distributed deadlocks and keeps one slow process from stalling the link it
// shares (WithMailboxLimit refuses rather than blocks). Producers append to
// in under the mutex. The consumer owns out: when it runs dry, it swaps in
// for it, so it takes the lock once per batch rather than once per item, and
// the two buffers are reused: a mailbox that is kept up with allocates
// nothing.
//
// It also knows how long its oldest item has waited, reading the clock once
// per batch rather than per item: when the first of a batch arrives, which
// stamps the oldest item of that batch exactly. Its stamps
// count from born, which is also the process's start, on the monotonic
// clock.
type mailbox struct {
	// The producers' fields, written under mu, then the consumer's own, each
	// within 64 bytes: between two batch swaps, a push and a pop write apart
	// (a push to a bounded mailbox reads kept).
	mu      sync.Mutex
	in      []item
	closed  bool
	notify  chan struct{} // capacity 1; single consumer
	pushed  int64         // see kept
	inSince int64         // the first arrival in the batch being filled (now)

	out  []item // consumer only
	head int    // consumer only
	// Producers count under mu; the consumer publishes what it has kept
	// with a plain store, the one it makes per item. No atomic is written by
	// both sides, so the send path has no contended atomic: what the
	// consumer passes over, or leaves at exit, it takes from pushed, under mu.
	kept atomic.Int64 // items received (Info.Received); written by the consumer only
	// outSince is when the consumer's batch started queueing (now), negated
	// once it is used up, which keeps the stamp for batchWait.
	outSince atomic.Int64
	peak     atomic.Int64 // the most queued at a batch swap
	born     time.Time

	beforeExit  int   // under mu: how many of in precede the exit, -1 if none pending
	beforeSince int64 // their batch stamp
}

func newMailbox() *mailbox {
	return &mailbox{notify: make(chan struct{}, 1), born: time.Now(), beforeExit: -1}
}

// now is the time since born, from 1: a stamp is never 0, which says none.
func (q *mailbox) now() int64 { return int64(time.Since(q.born)) + 1 }

func (q *mailbox) push(v item) bool {
	ok, _ := q.offer(v, 0, false)
	return ok
}

// offer queues v as push does, unless limit is set and the mailbox holds
// that many items already: then full is set. Quiet, it leaves the consumer
// unsignalled, which the caller owes it (wakes).
func (q *mailbox) offer(v item, limit int64, quiet bool) (ok, full bool) {
	q.mu.Lock()
	switch {
	case q.closed:
		q.mu.Unlock()
		return false, false
	case limit > 0 && q.pushed-q.kept.Load() >= limit:
		q.mu.Unlock()
		return false, true
	}
	if q.inSince == 0 {
		q.inSince = q.now()
	}
	q.in = append(q.in, v)
	q.pushed++
	q.mu.Unlock()
	if !quiet {
		q.signal()
	}
	return true, false
}

// wakes are the mailboxes an inbound link's frame queued to, quietly: each
// is signalled once the frame is dispatched, not as each message is queued
// (docs/DESIGN.md). Only the link's reader touches them.
type wakes struct{ boxes []*mailbox }

// add owes q a signal. A run of messages to one mailbox owes it one.
func (w *wakes) add(q *mailbox) {
	if n := len(w.boxes); n == 0 || w.boxes[n-1] != q {
		w.boxes = append(w.boxes, q)
	}
}

// signal pays what is owed. A list a frame grew past poolEnvelopes, more
// than the writer puts in one, is not kept.
func (w *wakes) signal() {
	for _, q := range w.boxes {
		q.signal()
	}
	clear(w.boxes)
	w.boxes = w.boxes[:0]
	if cap(w.boxes) > poolEnvelopes {
		w.boxes = nil
	}
}

// signal wakes the consumer if it waits, or its next wait if not: what it
// waits for is there to be seen. Any goroutine.
func (q *mailbox) signal() {
	select {
	case q.notify <- struct{}{}:
	default: // a signal is already waiting
	}
}

// trim releases both buffers only if neither has mail. Consumer only.
func (q *mailbox) trim() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.in) != 0 || q.head != len(q.out) {
		return false
	}
	q.in, q.out, q.head = nil, nil, 0
	return true
}

// len is how many items are queued, not yet kept or passed over.
func (q *mailbox) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int(q.pushed - q.kept.Load())
}

// tryPop takes the next item, which is queued no more: any but a Down is
// kept as it is taken, and a Down, which the consumer may pass over, is held
// until the consumer keeps it. Consumer only.
func (q *mailbox) tryPop() (item, bool) {
	if q.head == len(q.out) && !q.refill() {
		return item{}, false
	}
	v := q.out[q.head]
	q.out[q.head] = item{}
	q.head++
	if v.down == nil {
		q.keep()
	} else {
		q.hold()
	}
	if q.head == len(q.out) {
		q.outSince.Store(-q.outSince.Load())
	}
	return v, true
}

// keep counts an item tryPop took as received. Consumer only.
func (q *mailbox) keep() { q.kept.Store(q.kept.Load() + 1) }

// hold takes a Down tryPop took off the count of what was pushed: neither
// queued nor received unless the consumer keeps it. Consumer only.
func (q *mailbox) hold() {
	q.mu.Lock()
	q.pushed--
	q.mu.Unlock()
}

// keepHeld counts the Down held as pushed and received at once, under mu,
// where the depth is read. Consumer only.
func (q *mailbox) keepHeld() {
	q.mu.Lock()
	q.pushed++
	q.keep()
	q.mu.Unlock()
}

// received is how many items the consumer has kept.
func (q *mailbox) received() uint64 { return uint64(q.kept.Load()) }

// tookBatch is whether the last tryPop took the first item of a batch.
// Consumer only.
func (q *mailbox) tookBatch() bool { return q.head == 1 }

// markExit leaves the consumer its current batch and what is queued now.
// Later arrivals wait until Receive reports the exit, even on a busy mailbox.
func (q *mailbox) markExit() {
	q.mu.Lock()
	if q.beforeExit < 0 {
		q.beforeExit = len(q.in)
		q.beforeSince, q.inSince = q.inSince, 0
	}
	q.mu.Unlock()
}

// reportedExit lets a process that keeps receiving take the rest.
func (q *mailbox) reportedExit() {
	q.mu.Lock()
	if q.beforeExit > 0 { // reported before another refill: still one batch
		q.inSince = q.beforeSince
	}
	q.beforeExit = -1
	q.mu.Unlock()
}

// refill swaps the producers' buffer for the consumer's used-up one, whose
// slots tryPop has already cleared. Consumer only.
func (q *mailbox) refill() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n := int64(len(q.in)); n > q.peak.Load() { //nomutant:conditionals-boundary storing an equal peak changes nothing
		q.peak.Store(n)
	}
	q.head = 0
	stamp := q.inSince
	if n := q.beforeExit; n >= 0 {
		q.out, q.in = q.in[:n:n], q.in[n:]
		stamp = q.beforeSince
		q.beforeExit = 0 // the next refill finds nothing until reportedExit
	} else {
		q.out, q.in = q.in, q.out[:0]
		q.inSince = 0
	}
	if len(q.out) > 0 {
		q.outSince.Store(stamp)
	}
	return len(q.out) > 0
}

// batchWait is how long the batch the consumer takes from had waited at
// since, a time since born: from when its first item was queued. Consumer
// only.
func (q *mailbox) batchWait(since int64) time.Duration {
	o := q.outSince.Load()
	return time.Duration(since + 1 - max(o, -o))
}

// oldestStamp is when the oldest queued item was queued (now), 0 if none:
// exactly for the first item of a batch, and at most that long ago for the
// rest.
func (q *mailbox) oldestStamp() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if o := q.outSince.Load(); o > 0 {
		return o
	}
	if len(q.in) > 0 {
		if q.beforeExit > 0 {
			return q.beforeSince
		}
		return q.inSince
	}
	return 0
}

// close stops accepting items and returns those not yet swapped to the
// consumer. Any goroutine.
func (q *mailbox) close() []item {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	rest := q.in
	q.in = nil
	q.beforeExit = -1
	q.pushed -= int64(len(rest))
	return rest
}

// taken returns what the consumer swapped in but has not popped, which no
// longer counts as queued. Consumer only.
func (q *mailbox) taken() []item {
	rest := q.out[q.head:]
	q.mu.Lock()
	q.pushed -= int64(len(rest))
	q.mu.Unlock()
	q.out, q.head = nil, 0
	return rest
}

// linkQueue is an outbound link's queue, multi-producer and
// single-consumer. It is unbounded unless Config.MaxQueued or MaxQueuedBytes
// bound it (see offer): a link is its peer's own, so a full one refuses an
// item rather than block its producer. Producers append to in under the
// mutex; its writer takes everything queued at once with drain, lets go of
// what it wrote with release, and gives the batch's buffer back, for
// producers to fill next, with recycle.
type linkQueue struct {
	mu     sync.Mutex
	in     []*outEnv
	closed bool
	notify chan struct{} // capacity 1; single consumer
	// spare is the producers' next buffer, empty; consumer only.
	spare []*outEnv

	// What offer counts: items offered and not yet released, which the
	// consumer does once it is done with them rather than when it takes
	// them, and the bytes they were offered with. Guarded by mu, which the
	// consumer takes once per release.
	held, heldBytes int64
}

func newLinkQueue() *linkQueue {
	return &linkQueue{notify: make(chan struct{}, 1)}
}

// bound is how much a link's queue may hold before offer refuses more, in
// items and in bytes. Zero is no bound.
type bound struct{ items, bytes int64 }

// full reports whether a queue holding items and bytes has reached b.
func (b bound) full(items, bytes int64) bool {
	return (b.items > 0 && items >= b.items) || (b.bytes > 0 && bytes >= b.bytes)
}

// offer queues v, of size bytes, and holds it until the consumer releases
// it. It refuses v if the queue is closed, or if it is full, holding as much
// as limit allows already: then full is set. So v may carry the queue past
// limit's bytes, never past its items. What is offered with no limit counts
// all the same.
func (q *linkQueue) offer(v *outEnv, size int64, limit bound) (ok, full bool) {
	q.mu.Lock()
	switch {
	case q.closed:
		q.mu.Unlock()
		return false, false
	case limit.full(q.held, q.heldBytes):
		q.mu.Unlock()
		return false, true
	}
	q.held++
	q.heldBytes += size
	q.in = append(q.in, v)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return true, false
}

// release lets go of items that offer counted, of size bytes in all, once
// the consumer is done with them. Consumer only.
func (q *linkQueue) release(items, size int64) {
	q.mu.Lock()
	q.held -= items
	q.heldBytes -= size
	q.mu.Unlock()
}

// holding is what offer counts: the items offered and not yet released,
// and their bytes.
func (q *linkQueue) holding() (items, bytes int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int(q.held), int(q.heldBytes)
}

// drain takes everything queued, in a buffer that is the consumer's until it
// gives it to recycle. Consumer only.
func (q *linkQueue) drain() []*outEnv {
	q.mu.Lock()
	defer q.mu.Unlock()
	batch := q.in
	q.in, q.spare = q.spare, nil
	return batch
}

// recycle takes back batch, which drain returned and the consumer is done
// with, unless a burst grew it. Consumer only.
func (q *linkQueue) recycle(batch []*outEnv) {
	if cap(batch) <= poolEnvelopes {
		clear(batch)
		q.spare = batch[:0]
	}
}

// putBack returns items the consumer took but did not use to the front of
// the queue, unless it is closed; it reports whether it did. It keeps their
// buffer, which the consumer no longer recycles. Consumer only.
func (q *linkQueue) putBack(items []*outEnv) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.in = append(items, q.in...)
	return true
}

// sealIfEmpty stops accepting items if none are waiting, and reports
// whether it did. Consumer only.
func (q *linkQueue) sealIfEmpty() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.in) > 0 {
		return false
	}
	q.closed = true
	return true
}

// close stops accepting items and returns those not yet drained. Any
// goroutine.
func (q *linkQueue) close() []*outEnv {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	rest := q.in
	q.in = nil
	return rest
}
