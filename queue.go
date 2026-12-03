package proc

import (
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// queue is an unbounded multi-producer, single-consumer queue. Unbounded is
// deliberate: like Erlang, a send never blocks, which rules out distributed
// deadlocks and keeps one slow process from stalling the link it shares. A
// link's queue may be bounded all the same (see offer), since its link is
// its own: a full one refuses an item rather than block its producer.
//
// Producers append to in under the mutex. The consumer owns out: when it
// runs dry, it swaps in for it, so the consumer takes the lock once per batch
// rather than once per item, and the two buffers are reused, so a mailbox
// that is kept up with allocates nothing. A link's writer takes batches with
// drain instead, which hands each away and gives producers a new buffer.
//
// A stamped queue also knows how long its oldest item has waited, reading
// the clock once per batch rather than per item: when in goes from empty to
// holding something, which stamps the oldest item of that batch exactly.
type queue[T any] struct {
	mu     sync.Mutex
	in     []T
	closed bool
	notify chan struct{} // capacity 1; single consumer

	out  []T // consumer only
	head int // consumer only

	// Producers count under mu; the consumer publishes what it has taken
	// with a plain store. No counter is written by both sides, so the send
	// path has no contended atomic.
	pushed int64        // guarded by mu
	popped atomic.Int64 // written by the consumer only
	peak   atomic.Int64 // the most queued at a batch swap

	// What offer counts: items offered and not yet released, which the
	// consumer does once it is done with them rather than when it takes
	// them, and the bytes they were offered with. Guarded by mu, which the
	// consumer takes once per release.
	held, heldBytes int64

	stamped  bool
	inSince  int64        // guarded by mu: when in stopped being empty
	outSince atomic.Int64 // when the consumer's batch started queueing; 0 when used up
}

// newQueue returns a queue; a stamped one tracks the age oldestStamp reports.
func newQueue[T any](stamped bool) *queue[T] {
	return &queue[T]{notify: make(chan struct{}, 1), stamped: stamped}
}

func (q *queue[T]) push(v T) bool {
	ok, _ := q.pushBelow(v, 0)
	return ok
}

// pushBelow queues v as push does, unless limit is set and the queue holds
// that many items already: then full is set.
func (q *queue[T]) pushBelow(v T, limit int64) (ok, full bool) {
	q.mu.Lock()
	switch {
	case q.closed:
		q.mu.Unlock()
		return false, false
	case limit > 0 && q.pushed-q.popped.Load() >= limit:
		q.mu.Unlock()
		return false, true
	}
	q.put(v)
	return true, false
}

// put queues v and wakes the consumer. It is called holding mu, which it
// lets go.
func (q *queue[T]) put(v T) {
	if q.stamped && len(q.in) == 0 {
		q.inSince = time.Now().UnixNano()
	}
	q.in = append(q.in, v)
	q.pushed++
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// bound is how much a queue may hold before offer refuses more, in items
// and in bytes. Zero is no bound.
type bound struct{ items, bytes int64 }

// full reports whether a queue holding items and bytes has reached b.
func (b bound) full(items, bytes int64) bool {
	return b.items > 0 && items >= b.items || b.bytes > 0 && bytes >= b.bytes
}

// offer queues v, of size bytes, as push does, and holds it until the
// consumer releases it. It refuses v if the queue is closed, or if it is
// full, holding as much as limit allows already: then full is set. So v may
// carry the queue past limit's bytes, never past its items. What is offered
// with no limit counts all the same. Not for stamped queues.
func (q *queue[T]) offer(v T, size int64, limit bound) (ok, full bool) {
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
	q.put(v)
	return true, false
}

// release lets go of items that offer counted, of size bytes in all, once
// the consumer is done with them. Consumer only.
func (q *queue[T]) release(items, size int64) {
	q.mu.Lock()
	q.held -= items
	q.heldBytes -= size
	q.mu.Unlock()
}

// holding is what offer counts: the items offered and not yet released,
// and their bytes.
func (q *queue[T]) holding() (items, bytes int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int(q.held), int(q.heldBytes)
}

// len is how many items are queued, taken by neither tryPop nor drain.
func (q *queue[T]) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int(q.pushed - q.popped.Load())
}

// tryPop takes the next item. Consumer only.
func (q *queue[T]) tryPop() (T, bool) {
	var zero T
	if q.head == len(q.out) && !q.refill() {
		return zero, false
	}
	v := q.out[q.head]
	q.out[q.head] = zero
	q.head++
	q.popped.Store(q.popped.Load() + 1)
	if q.stamped && q.head == len(q.out) {
		q.outSince.Store(0)
	}
	return v, true
}

// tookBatch is whether the last tryPop took the first item of a batch.
// Consumer only.
func (q *queue[T]) tookBatch() bool { return q.head == 1 }

// refill swaps the producers' buffer for the consumer's used-up one, whose
// slots tryPop has already cleared. Consumer only.
func (q *queue[T]) refill() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.out, q.in = q.in, q.out[:0]
	q.head = 0
	if n := int64(len(q.out)); n > q.peak.Load() { //nomutant:conditionals-boundary storing an equal peak changes nothing
		q.peak.Store(n)
	}
	if q.stamped && len(q.out) > 0 {
		q.outSince.Store(q.inSince)
	}
	return len(q.out) > 0
}

// oldestStamp is when the oldest queued item was queued, in unix nanos, 0
// if none: exactly for the first item of a batch, and at most that long ago
// for the rest. Stamped queues only.
func (q *queue[T]) oldestStamp() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if o := q.outSince.Load(); o != 0 {
		return o
	}
	if len(q.in) > 0 {
		return q.inSince
	}
	return 0
}

// drain takes everything queued, for a consumer that handles batches. The
// slice is the consumer's, never reused by the queue: a link's writer hands
// it to gRPC, which may read it after Send returns. Consumer only; do not
// mix with tryPop.
func (q *queue[T]) drain() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.in) == 0 {
		return nil // never the producers' buffer
	}
	batch := q.in
	q.in = make([]T, 0, len(batch))
	q.popped.Store(q.popped.Load() + int64(len(batch)))
	return batch
}

// putBack returns items the consumer took but did not use to the front of
// the queue, unless it is closed; it reports whether it did. Consumer only;
// not for stamped queues.
func (q *queue[T]) putBack(items []T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.in = append(slices.Clone(items), q.in...) // items may share a frame's backing array
	q.pushed += int64(len(items))
	return true
}

// sealIfEmpty stops accepting items if none are waiting, and reports
// whether it did. Consumer only.
func (q *queue[T]) sealIfEmpty() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.in) > 0 {
		return false
	}
	q.closed = true
	return true
}

// close stops accepting items and returns those not yet swapped to the
// consumer. Any goroutine.
func (q *queue[T]) close() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	rest := q.in
	q.in = nil
	q.pushed -= int64(len(rest))
	return rest
}

// taken returns what the consumer swapped in but has not popped. Consumer only.
func (q *queue[T]) taken() []T {
	rest := q.out[q.head:]
	q.popped.Store(q.popped.Load() + int64(len(rest)))
	q.out, q.head = nil, 0
	return rest
}
