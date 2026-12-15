package proc

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// it is a mailbox item told apart by n.
func it(n uint64) item { return item{ref: n} }

// refs are the items' n.
func refs(items []item) []uint64 {
	var out []uint64
	for _, v := range items {
		out = append(out, v.ref)
	}
	return out
}

// env is an envelope told apart by n.
func env(n uint64) *outEnv { return &outEnv{Envelope: procv1.Envelope{Ref: n}} }

// envRefs are the envelopes' n.
func envRefs(envs []*outEnv) []uint64 {
	var out []uint64
	for _, e := range envs {
		out = append(out, e.GetRef())
	}
	return out
}

// offerUnbounded offers v to q with no bound, as a test queues an envelope
// by hand.
func offerUnbounded(q *linkQueue, v *outEnv) bool {
	ok, _ := q.offer(v, int64(len(v.GetBody())), bound{})
	return ok
}

// waiting is how many envelopes wait in q to be drained.
func waiting(q *linkQueue) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.in)
}

// The mailbox's producers' fields take its first 64 bytes, and the
// consumer's start after them.
func TestMailboxKeepsItsSidesApart(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("the layout is for 64-bit")
	}
	if off := unsafe.Offsetof(mailbox{}.out); off != 64 {
		t.Fatalf("the consumer's fields start at %d", off)
	}
}

// A quiet offer queues without a signal, which a link's wakes owe its
// mailbox: a run of messages to one mailbox owes one, and signalling pays
// each owed, once.
func TestAFramesMailboxesAreSignalledOnce(t *testing.T) {
	signalled := func(q *mailbox) bool {
		select {
		case <-q.notify:
			return true
		default:
			return false
		}
	}
	a, b := newMailbox(), newMailbox()
	var w wakes
	for _, q := range []*mailbox{a, a, b, a} {
		if ok, _ := q.offer(item{}, 0, true); !ok {
			t.Fatal("not queued")
		}
		w.add(q)
	}
	if signalled(a) || signalled(b) {
		t.Fatal("a quiet offer signalled")
	}
	if len(w.boxes) != 3 {
		t.Fatalf("%d signals owed, want 3", len(w.boxes))
	}
	w.signal()
	if sa, sb := signalled(a), signalled(b); !sa || !sb || len(w.boxes) != 0 {
		t.Fatalf("signalled %v %v, %d still owed", sa, sb, len(w.boxes))
	}
	if a.len() != 3 || b.len() != 1 {
		t.Fatalf("queued %d and %d", a.len(), b.len())
	}
	// A list a frame grew past a writer's frame is not kept.
	for _, c := range []struct {
		cap  int
		kept bool
	}{{poolEnvelopes, true}, {poolEnvelopes + 1, false}} {
		w.boxes = make([]*mailbox, 1, c.cap)
		w.boxes[0] = a
		w.signal()
		if kept := w.boxes != nil; kept != c.kept {
			t.Errorf("a list of %d kept: %v", c.cap, kept)
		}
	}
}

func TestMailbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMailbox()
		if _, ok := q.tryPop(); ok || q.oldestStamp() != 0 {
			t.Fatal("empty")
		}
		before := q.now()
		for i := uint64(1); i <= 3; i++ {
			q.push(it(i))
		}
		// Before the consumer takes a batch, the oldest is when the first came.
		first := q.oldestStamp()
		if q.len() != 3 || first < before || first > q.now() {
			t.Fatalf("len %d oldest %d", q.len(), first)
		}
		// Any item but a Down is kept as it is taken.
		if v, _ := q.tryPop(); v.ref != 1 || q.oldestStamp() != first || !q.tookBatch() || q.len() != 2 || q.received() != 1 {
			t.Fatalf("pop %d oldest %d len %d", v.ref, q.oldestStamp(), q.len())
		}
		q.push(it(4)) // lands in the producers' buffer while the consumer holds 2, 3
		for want := uint64(2); want <= 4; want++ {
			if v, ok := q.tryPop(); !ok || v.ref != want {
				t.Fatalf("pop %d: %d %v", want, v.ref, ok)
			}
		}
		if q.len() != 0 || q.oldestStamp() != 0 || q.received() != 4 {
			t.Fatalf("drained mailbox: len %d, %d received", q.len(), q.received())
		}
		// A Down taken is queued no more, and received only once it is kept:
		// passed over, it never is.
		q.push(item{down: &Down{}})
		q.tryPop()
		if q.len() != 0 || q.received() != 4 {
			t.Fatalf("Down taken: len %d, %d received", q.len(), q.received())
		}
		if ok, full := q.offer(it(5), 1, false); !ok || full { // a mailbox of one has room while a Down is held
			t.Fatalf("offer while a Down is held: %v %v", ok, full)
		}
		q.tryPop()
		q.push(item{down: &Down{}})
		q.tryPop()
		q.keepHeld()
		if q.len() != 0 || q.received() != 6 {
			t.Fatalf("Down kept: len %d, %d received", q.len(), q.received())
		}
		// Buffers are reused: a mailbox that is kept up with stops allocating.
		if n := testing.AllocsPerRun(100, func() { q.push(it(1)); q.tryPop() }); n != 0 {
			t.Fatalf("%v allocs per push and pop", n)
		}
		// What the consumer swapped in but did not pop, and what producers
		// queued since, are both returned once the mailbox closes.
		q.push(it(5))
		q.push(it(6))
		q.tryPop()
		q.push(it(7))
		q.markExit()
		rest := append(q.taken(), q.close()...)
		if !slices.Equal(refs(rest), []uint64{6, 7}) || q.len() != 0 {
			t.Fatalf("rest %v, len %d", refs(rest), q.len())
		}
		if q.push(it(8)) {
			t.Fatal("push after close")
		}
		if _, ok := q.tryPop(); ok {
			t.Fatal("pop after close")
		}
	})
}

// Guards I49.
func TestTrimWhileSending(t *testing.T) {
	q := newMailbox()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range uint64(100) {
			q.push(it(i))
		}
	}()
	for range 100 {
		q.trim()
	}
	<-done
	for i := range uint64(100) {
		if v, ok := q.tryPop(); !ok || v.ref != i {
			t.Fatalf("want %d, got %d, %t", i, v.ref, ok)
		}
	}
}

// Guards I49.
func TestTrimReleasesBothBuffers(t *testing.T) {
	q := newMailbox()
	q.push(it(1))
	q.push(it(2))
	q.tryPop()
	q.push(it(3))
	q.tryPop()
	q.tryPop()
	if cap(q.in) == 0 || cap(q.out) == 0 {
		t.Fatal("need both buffers")
	}
	if !q.trim() || q.in != nil || q.out != nil || q.head != 0 {
		t.Fatal("kept a buffer or its cursor")
	}
	if q.received() != 3 || q.peak.Load() != 2 || q.oldestStamp() != 0 {
		t.Fatal("trim changed the mailbox statistics")
	}
}

// A link's queue hands over batches, each in a buffer that is its
// consumer's alone until it gives it back.
func TestLinkQueueDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newLinkQueue()
		offerUnbounded(d, env(1))
		offerUnbounded(d, env(2))
		first := d.drain()
		if len(first) != 2 || waiting(d) != 0 {
			t.Fatalf("batch %v", envRefs(first))
		}
		offerUnbounded(d, env(3))
		if b := d.drain(); !slices.Equal(envRefs(b), []uint64{3}) {
			t.Fatalf("batch %v", envRefs(b))
		}
		offerUnbounded(d, env(4))
		offerUnbounded(d, env(5))
		if b := d.drain(); !slices.Equal(envRefs(b), []uint64{4, 5}) || !slices.Equal(envRefs(first), []uint64{1, 2}) {
			t.Fatalf("batch %v, the first %v", envRefs(b), envRefs(first))
		}
		if d.drain() != nil {
			t.Fatal("an empty queue drained a batch")
		}
	})
}

// A buffer given back holds no envelope and is the producers' after the
// next drain, so a queue that is kept up with allocates nothing. One a burst
// grew is let go, and the empty batch of an empty queue takes no buffer's
// place.
func TestLinkQueueRecycles(t *testing.T) {
	q := newLinkQueue()
	e := env(1)
	turn := func() {
		offerUnbounded(q, e)
		b := q.drain()
		q.recycle(b)
		if b[0] != nil {
			t.Fatal("a buffer given back holds its envelope")
		}
		q.recycle(q.drain())
	}
	turn()
	turn()
	if n := testing.AllocsPerRun(100, turn); n != 0 {
		t.Errorf("a queue kept up with allocated %v times a batch", n)
	}

	// The producers have it then, and it is not given them again before it
	// is back: the batches drained since are not written over.
	offerUnbounded(q, env(2))
	second := q.drain()
	offerUnbounded(q, env(3))
	third := q.drain()
	offerUnbounded(q, env(4))
	if !slices.Equal(envRefs(second), []uint64{2}) || !slices.Equal(envRefs(third), []uint64{3}) {
		t.Errorf("batches %v and %v, not given back, were written over", envRefs(second), envRefs(third))
	}

	for size, kept := range map[int]bool{poolEnvelopes: true, poolEnvelopes + 1: false} {
		q := newLinkQueue()
		q.recycle(make([]*outEnv, size))
		if got := cap(q.spare) == size; got != kept {
			t.Errorf("a buffer of %d envelopes kept: %t", size, got)
		}
	}
}

// putBack returns items to the front of an open queue, and refuses a closed
// one.
// Guards I01.
func TestLinkQueuePutBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newLinkQueue()
		offerUnbounded(q, env(3))
		if !q.putBack([]*outEnv{env(1), env(2)}) || waiting(q) != 3 {
			t.Fatal("put back refused")
		}
		if got := q.drain(); !slices.Equal(envRefs(got), []uint64{1, 2, 3}) {
			t.Fatalf("got %v", envRefs(got))
		}
		q.close()
		if q.putBack([]*outEnv{env(4)}) {
			t.Fatal("put back into a closed queue")
		}
	})
}

// A queue sealed once its consumer has everything refuses what comes later,
// and one that still holds items stays open.
func TestLinkQueueSealIfEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newLinkQueue()
		offerUnbounded(q, env(1))
		if q.sealIfEmpty() {
			t.Fatal("sealed with an item waiting")
		}
		q.drain()
		if !q.sealIfEmpty() || offerUnbounded(q, env(2)) {
			t.Fatal("a sealed queue took an item")
		}
	})
}

// A bound refuses what is offered under it once the queue holds as much as
// it allows, by items or by bytes, counting everything offered until the
// consumer releases it: taking it is not enough.
func TestLinkQueueBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newLinkQueue()
		two := bound{items: 2}
		for i := range uint64(2) {
			if ok, full := q.offer(env(i), 10, two); !ok || full {
				t.Fatalf("offer %d refused", i)
			}
		}
		if ok, full := q.offer(env(2), 10, two); ok || !full {
			t.Fatal("a full queue took an item")
		}
		// No bound: taken, and counted.
		if ok, _ := q.offer(env(3), 10, bound{}); !ok {
			t.Fatal("an offer with no bound refused")
		}
		if items, bytes := q.holding(); items != 3 || bytes != 30 {
			t.Fatalf("holding %d, %d bytes", items, bytes)
		}
		q.drain()
		if ok, _ := q.offer(env(4), 10, two); ok {
			t.Fatal("room before the consumer released anything")
		}
		q.release(2, 20)
		if ok, _ := q.offer(env(4), 10, two); !ok {
			t.Fatal("no room after a release")
		}
		if items, bytes := q.holding(); items != 2 || bytes != 20 {
			t.Fatalf("holding %d, %d bytes", items, bytes)
		}

		// The item that reaches the bytes goes in; the next waits for room.
		b := newLinkQueue()
		kb := bound{bytes: 1000}
		for _, size := range []int64{600, 600} {
			if ok, _ := b.offer(env(0), size, kb); !ok {
				t.Fatalf("%d bytes refused", size)
			}
		}
		if ok, full := b.offer(env(0), 1, kb); ok || !full {
			t.Fatal("took an item past the bytes")
		}
		b.release(1, 600)
		if ok, _ := b.offer(env(0), 1, kb); !ok {
			t.Fatal("no room after a release")
		}

		// Closed is not full.
		b.close()
		if ok, full := b.offer(env(0), 0, bound{}); ok || full {
			t.Fatal("a closed queue")
		}
	})
}

// A mailbox's oldest item is the first of what waits, one alone included: a
// later push does not restamp it, and a mailbox its consumer has used up
// holds nothing old, even once the consumer looks again.
func TestMailboxStampsTheFirstOfABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMailbox()
		first := q.now()
		q.push(it(1))
		if got := q.oldestStamp(); got != first {
			t.Fatalf("one item: oldest %d, want %d", got, first)
		}
		time.Sleep(time.Second)
		q.push(it(2))
		if got := q.oldestStamp(); got != first {
			t.Fatalf("two items: oldest %d, want %d", got, first)
		}
		for range 2 {
			q.tryPop()
		}
		if _, ok := q.tryPop(); ok {
			t.Fatal("popped from an empty mailbox")
		}
		if got := q.oldestStamp(); got != 0 {
			t.Fatalf("empty: oldest %d", got)
		}
	})
}

// An exit splits a batch. Both halves keep their own first arrival time.
func TestAnExitSplitsABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMailbox()
		first := q.now()
		q.push(it(1))
		q.markExit()
		time.Sleep(time.Second)
		second := q.now()
		q.push(it(2))
		if got := q.oldestStamp(); got != first {
			t.Fatalf("oldest before the exit: %d, want %d", got, first)
		}
		if _, ok := q.tryPop(); !ok || q.peak.Load() != 2 || q.outSince.Load() != -first {
			t.Fatal("lost the peak or stamp of the first batch")
		}
		if _, ok := q.tryPop(); ok || q.oldestStamp() != second {
			t.Fatal("lost the exit or the second batch's stamp")
		}
		q.reportedExit()
		if _, ok := q.tryPop(); !ok || q.outSince.Load() != -second {
			t.Fatal("lost the second batch or its stamp")
		}
	})
}

// A second exit cannot move the first one behind later mail.
func TestAnExitMarkedOnAnEmptyMailboxStaysFirst(t *testing.T) {
	q := newMailbox()
	q.markExit()
	q.push(it(1))
	q.markExit()
	if _, ok := q.tryPop(); ok {
		t.Fatal("took mail ahead of the first exit")
	}
	q.reportedExit()
	if got, ok := q.tryPop(); !ok || got.ref != 1 {
		t.Fatal("lost the mail after the exit")
	}
}

// Mail can arrive between an empty pop and Receive seeing the cancellation.
func TestAnExitReportedBeforeRefillKeepsTheStamp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMailbox()
		first := q.now()
		q.push(it(1))
		q.markExit()
		time.Sleep(time.Second)
		q.push(it(2))
		q.reportedExit()
		if got := q.oldestStamp(); got != first {
			t.Fatalf("oldest after reporting the exit: %d, want %d", got, first)
		}
	})
}

// A process can exit between picking its mailbox and taking its snapshot.
func TestMailboxSnapshotAfterExit(t *testing.T) {
	p := &proc{mbox: newMailbox(), started: time.Now()}
	p.mbox.push(it(1))
	seen := most{p: p, depth: p.mbox.len()}
	p.mbox.close()
	if got := p.mbox.oldestStamp(); got != 0 {
		t.Fatalf("closed mailbox still has a stamp: %d", got)
	}
	if got := seen.info().Mailbox; got.Depth != 1 || got.Peak != 1 {
		t.Fatalf("snapshot after exit: %+v", got)
	}
}

// A stamp is never 0, which says none: not even one made a nanosecond after
// the mailbox was.
func TestMailboxStampsAreNeverNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMailbox()
		time.Sleep(time.Nanosecond)
		q.push(it(1))
		if q.oldestStamp() == 0 {
			t.Fatal("a queued item stamped as none")
		}
	})
}

// A bound is reached at its count exactly, in items or in bytes, the
// smallest included.
func TestLinkQueueBoundIsReachedExactly(t *testing.T) {
	for _, c := range []struct {
		name  string
		limit bound
		size  int64
	}{
		{"one item", bound{items: 1}, 0},
		{"one byte", bound{bytes: 1}, 1},
		{"the bytes exactly", bound{bytes: 1000}, 1000},
	} {
		q := newLinkQueue()
		if ok, _ := q.offer(env(0), c.size, c.limit); !ok {
			t.Fatalf("%s: the first offer refused", c.name)
		}
		if ok, full := q.offer(env(0), 0, c.limit); ok || !full {
			t.Fatalf("%s: took an item past the bound", c.name)
		}
	}
}

// An offer a closed queue refuses lets go of the queue's lock.
func TestLinkQueueOfferToAClosedQueueUnlocks(t *testing.T) {
	q := newLinkQueue()
	q.close()
	if ok, _ := q.offer(env(0), 0, bound{}); ok {
		t.Fatal("a closed queue took an item")
	}
	if !q.mu.TryLock() {
		t.Fatal("the refused offer kept the queue locked")
	}
	q.mu.Unlock()
}

// What taken returns is taken: the consumer finds none of it again, and
// pops what comes later.
func TestMailboxTakenLeavesNothingToPop(t *testing.T) {
	q := newMailbox()
	q.push(it(1))
	q.push(it(2))
	q.tryPop()
	if rest := q.taken(); !slices.Equal(refs(rest), []uint64{2}) {
		t.Fatalf("taken %v", refs(rest))
	}
	if v, ok := q.tryPop(); ok {
		t.Fatalf("popped %d again", v.ref)
	}
	q.push(it(3))
	if v, ok := q.tryPop(); !ok || v.ref != 3 {
		t.Fatalf("pop %d %v", v.ref, ok)
	}
}
