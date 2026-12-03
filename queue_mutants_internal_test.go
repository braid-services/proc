package proc

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// A stamped queue's oldest item is the first of what waits, one alone
// included: a later push does not restamp it, and a queue its consumer has
// used up holds nothing old, even once the consumer looks again.
func TestQueueStampsTheFirstOfABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newQueue[int](true)
		first := time.Now().UnixNano()
		q.push(1)
		if got := q.oldestStamp(); got != first {
			t.Fatalf("one item: oldest %d, want %d", got, first)
		}
		time.Sleep(time.Second)
		q.push(2)
		if got := q.oldestStamp(); got != first {
			t.Fatalf("two items: oldest %d, want %d", got, first)
		}
		for range 2 {
			q.tryPop()
		}
		if _, ok := q.tryPop(); ok {
			t.Fatal("popped from an empty queue")
		}
		if got := q.oldestStamp(); got != 0 {
			t.Fatalf("empty: oldest %d", got)
		}
	})
}

// A bound is reached at its count exactly, in items or in bytes, the
// smallest included.
func TestQueueBoundIsReachedExactly(t *testing.T) {
	for _, c := range []struct {
		name  string
		limit bound
		size  int64
	}{
		{"one item", bound{items: 1}, 0},
		{"one byte", bound{bytes: 1}, 1},
		{"the bytes exactly", bound{bytes: 1000}, 1000},
	} {
		q := newQueue[int](false)
		if ok, _ := q.offer(0, c.size, c.limit); !ok {
			t.Fatalf("%s: the first offer refused", c.name)
		}
		if ok, full := q.offer(0, 0, c.limit); ok || !full {
			t.Fatalf("%s: took an item past the bound", c.name)
		}
	}
}

// An offer a closed queue refuses lets go of the queue's lock.
func TestQueueOfferToAClosedQueueUnlocks(t *testing.T) {
	q := newQueue[int](false)
	q.close()
	if ok, _ := q.offer(0, 0, bound{}); ok {
		t.Fatal("a closed queue took an item")
	}
	if !q.mu.TryLock() {
		t.Fatal("the refused offer kept the queue locked")
	}
	q.mu.Unlock()
}

// What taken returns is taken: the consumer finds none of it again, and
// pops what comes later.
func TestQueueTakenLeavesNothingToPop(t *testing.T) {
	q := newQueue[int](false)
	q.push(1)
	q.push(2)
	q.tryPop()
	if rest := q.taken(); !slices.Equal(rest, []int{2}) {
		t.Fatalf("taken %v", rest)
	}
	if v, ok := q.tryPop(); ok {
		t.Fatalf("popped %d again", v)
	}
	q.push(3)
	if v, ok := q.tryPop(); !ok || v != 3 {
		t.Fatalf("pop %d %v", v, ok)
	}
}
