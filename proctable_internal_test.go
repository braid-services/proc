package proc

import (
	"maps"
	"slices"
	"testing"
)

// procTableUnderTest drives a node's procTable under its lock and checks it
// against the processes it should hold.
type procTableUnderTest struct {
	t     *testing.T
	tab   *procTable
	procs map[uint64]*proc
}

func (u *procTableUnderTest) add(id uint64) {
	p := &proc{pid: PID{Node: "a", Incarnation: 1, ID: id}, mbox: newMailbox(), cancel: func(error) {}} // what Stop ends
	u.tab.store(p)
	u.procs[id] = p
}

func (u *procTableUnderTest) drop(id uint64) {
	u.tab.delete(id)
	delete(u.procs, id)
}

func (u *procTableUnderTest) size() int { return len(*u.tab.slots.Load()) }

// distance is how many slots past its ID's the process with ID id sits.
func (u *procTableUnderTest) distance(id uint64) uint64 {
	s := *u.tab.slots.Load()
	mask := uint64(len(s) - 1)
	for i := range s {
		if p := s[i].Load(); p != nil && p != gone && p.pid.ID == id {
			return (uint64(i) - id*spread) & mask
		}
	}
	u.t.Fatalf("%d is in no slot", id)
	return 0
}

// check finds every process, by load and in all, and the table's counts:
// len the processes, used the slots not nil.
func (u *procTableUnderTest) check(when string) {
	u.t.Helper()
	for id, p := range u.procs {
		if u.tab.get(id) != p || u.tab.load(id) != p {
			u.t.Fatalf("%s: %d not found", when, id)
		}
	}
	var got []uint64
	for _, p := range u.tab.all() {
		got = append(got, p.pid.ID)
	}
	if want := slices.Sorted(maps.Keys(u.procs)); !slices.Equal(slices.Sorted(slices.Values(got)), want) {
		u.t.Fatalf("%s: all is %v, want %v", when, got, want)
	}
	used := 0
	for i := range *u.tab.slots.Load() {
		if (*u.tab.slots.Load())[i].Load() != nil {
			used++
		}
	}
	if u.tab.len != len(u.procs) || u.tab.used != used {
		u.t.Fatalf("%s: len %d used %d, want %d and %d", when, u.tab.len, u.tab.used, len(u.procs), used)
	}
}

// The table finds each process past the slots others took before it from
// its own, takes back for a spawn a slot an exit freed, and grows and
// shrinks with the processes it holds, in a table at least four times as
// long.
func TestProcTable(t *testing.T) {
	n := newTestNode(t, "a")
	n.mu.Lock()
	defer n.mu.Unlock()
	u := &procTableUnderTest{t: t, tab: &n.procs, procs: map[uint64]*proc{}}
	if u.size() != 64 {
		t.Fatalf("an empty table is %d long", u.size())
	}
	// 1, 65 and 129 share a slot of 64: each is found past the others, and
	// 0, the node's own ID, never matches a slot an exit freed.
	u.add(1)
	u.add(65)
	u.add(129)
	u.check("three in one slot")
	u.drop(65)
	u.drop(65) // not held
	if u.tab.get(65) != nil {
		t.Fatal("found an exited process")
	}
	u.add(64) // 0's slot
	u.drop(64)
	if u.tab.get(0) != nil {
		t.Fatal("ID 0 found the mark of an exit")
	}
	u.check("two exits")
	used := u.tab.used
	u.add(193) // takes 65's slot
	if u.check("a slot taken back"); u.tab.used != used {
		t.Fatalf("a spawn into a freed slot used %d, want %d", u.tab.used, used)
	}
	// Spawns use 48 slots of 64; the next moves the processes to a table of
	// 256, which drops the marks.
	id := uint64(1000)
	for ; u.tab.used < 48; id++ {
		u.add(id)
	}
	if u.check("48 used"); u.size() != 64 {
		t.Fatalf("48 used of %d", u.size())
	}
	u.add(id)
	if u.check("grown"); u.size() != 256 || u.tab.used != u.tab.len {
		t.Fatalf("%d held in %d, %d used", u.tab.len, u.size(), u.tab.used)
	}
	// Down to 16 it stays, as a table for 16 is 128 long; at 15 it is 64.
	for _, id := range slices.Sorted(maps.Keys(u.procs))[16:] {
		u.drop(id)
	}
	if u.check("16 left"); u.size() != 256 {
		t.Fatalf("16 left in %d, want 256", u.size())
	}
	u.drop(slices.Max(slices.Collect(maps.Keys(u.procs))))
	if u.check("shrunk"); u.size() != 64 || u.tab.used != 15 {
		t.Fatalf("15 left in %d, %d used", u.size(), u.tab.used)
	}
}

// IDs handed out in order lie spread over the table: a thousand
// long-lived processes, then a thousand whose IDs come round to the same
// slots, each sit within a few slots of their own.
func TestProcTableSpreadsIDs(t *testing.T) {
	n := newTestNode(t, "a")
	n.mu.Lock()
	defer n.mu.Unlock()
	u := &procTableUnderTest{t: t, tab: &n.procs, procs: map[uint64]*proc{}}
	for id := range uint64(1000) {
		u.add(id + 1)
	}
	size := uint64(u.size())
	for id := range uint64(1000) {
		u.add(size + id + 1)
	}
	u.check("wrapped")
	if u.size() != int(size) {
		t.Fatalf("grew from %d to %d", size, u.size())
	}
	var far uint64
	for id := range u.procs {
		far = max(far, u.distance(id))
	}
	if far > 8 {
		t.Fatalf("a process sits %d slots past its own", far)
	}
}
