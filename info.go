package proc

import (
	"cmp"
	"context"
	"iter"
	"slices"
	"strconv"
	"time"
)

// The pprof labels a process's goroutine carries, as do the goroutines it
// starts, which inherit them: a profile splits by them.
const (
	ProfileLabel = "proc.label" // WithLabel
	ProfilePID   = "proc.pid"   // PID.String
	ProfileName  = "proc.name"  // WithName; absent for an unnamed process
)

// State is where a process is in its loop.
type State uint8

const (
	StateIdle         State = iota // blocked in Receive
	StateRunning                   // running its function, outside Receive
	StateWaitingReply              // a call made as it is in flight, from any goroutine
	StateExiting                   // its function has returned, and it is being torn down
)

var processStates = [...]string{"idle", "running", "waiting-reply", "exiting"}

// String names s: "idle", "running", "waiting-reply" or "exiting".
func (s State) String() string { return enumName(processStates[:], int(s), "State") }

// MailboxInfo is a snapshot of a mailbox.
type MailboxInfo struct {
	Depth int // items queued and not yet taken
	Peak  int // the most it held when Receive took a batch, or Depth if more
	// OldestAge is how long the oldest queued message has waited, 0 when
	// empty. It is read from when its batch started queueing: exact for the
	// first message of a burst, an upper bound for later ones.
	OldestAge time.Duration
	Limit     int // WithMailboxLimit; 0 is none
}

// Info is a snapshot of one process, the same for local inspection,
// the Inspector service and any tool built on either.
type Info struct {
	PID           PID
	Name          string    // WithName; "" for an unnamed process
	Label         string    // WithLabel; the low-cardinality key for metrics
	Type          string    // the Go type of M, for display
	Parent        PID       // the spawning process, for Process.Spawn and SpawnMonitor; zero for Node.Spawn
	State         State     // waiting-reply while a call it made is in flight, from any goroutine, unless exiting
	StartedAt     time.Time // when it was spawned
	Mailbox       MailboxInfo
	Received      uint64 // items taken from the mailbox: messages, calls, Downs, Exiteds; not a Down Demonitor took back
	Sent          uint64 // messages and calls it sent, failed ones included, but not a call whose ctx was done already
	CallsInFlight uint32 // calls it is waiting on
	// Calls are the calls it is waiting on, oldest first, and no more than
	// the 16 oldest.
	Calls []CallInfo
	// Unanswered is how many calls to it, queued or taken, it has not
	// answered, those whose callers have given up among them.
	Unanswered  int
	LastMessage string // proto full name of the last body taken from the mailbox
	Monitors    int    // held by this process
	Links       int    // process links held by this one: whose exits end it, or reach it as an Exited
	Watchers    int    // processes monitoring or linked to this one
	TrapExit    bool   // see Process.SetTrapExit
	// Busy is the time it has not spent waiting in Receive since it started,
	// waits in Call included: its growth between two snapshots over the time
	// between them is the share of that time it was busy, near 1 for a
	// process that is never idle.
	Busy time.Duration
	// BusyFor is the time since its last wait in Receive ended, or it took
	// what was queued for it, or it started: at least how long it has been on
	// its current message, or on what woke it, such as a timeout. 0 while it
	// waits.
	BusyFor time.Duration
}

// CallInfo is a call a process is waiting on.
type CallInfo struct {
	To    PID       // the process it called; its Node alone for a call by name
	Name  string    // the name it called; "" for a call to a PID
	Type  string    // the proto full name of the request
	Since time.Time // when the call began
}

// LinkState is the state of a link to a peer.
type LinkState uint8

//nomutant:arithmetic-base iota - 1 overflows LinkState, which does not compile
const (
	LinkUp   LinkState = iota + 1 // the link is up
	LinkDown                      // an outbound link whose dials are backed off (see LinkInfo.RetryAt)
)

var linkStates = [...]string{"", "up", "down"}

// String names s: "up" or "down".
func (s LinkState) String() string { return enumName(linkStates[:], int(s), "LinkState") }

// enumName is v's entry in names, or type(v) for a value outside them: a
// peer or a newer Inspector can send one, and a String must not panic.
func enumName(names []string, v int, typ string) string {
	if v < len(names) && names[v] != "" {
		return names[v]
	}
	return typ + "(" + strconv.Itoa(v) + ")"
}

// LinkInfo describes one direction of traffic with a peer.
type LinkInfo struct {
	Peer          NodeID    // the peer, its Incarnation 0 for a link that is down
	Outbound      bool      // this node opened the stream
	State         LinkState // LinkUp, or LinkDown for one whose dials are backed off
	EstablishedAt time.Time // when it came up; zero for one that is down
	Reconnects    uint64    // outbound: the links to the peer this node dialed before this one
	Messages      uint64    // envelopes: messages, calls, replies, monitors, downs
	Bytes         uint64    // message bodies carried, not counting framing
	Queued        int       // outbound: envelopes waiting to be written
	QueuedBytes   int       // outbound: their bodies' bytes, as Bytes counts them
	LastError     string    // why dials to the peer failed, or its link ended young; set with RetryAt
	// Sessions counts the sessions with the peer that have ended: each time
	// this node declared it down, or learned that the peer had declared this
	// node down. One that keeps growing is a peer whose links keep breaking.
	// It is the count the handshake agreed on, so it may go back to 0: a
	// restarted peer that dials first sends 0, and a Membership's event for
	// a new incarnation of the peer sets it to 0.
	Sessions uint64
	// RetryAt is set on an outbound link that is down because dials to the
	// peer failed, or its last link ended within DialTimeout of coming up:
	// sends to the peer fail at once until then, and the first
	// send after it dials again (Config.DialBackoff). It may be in the past:
	// nothing has been sent since, or that dial is under way. Such a link's
	// Peer has no Incarnation, which only a dial that succeeds learns.
	RetryAt time.Time
}

// NodeInfo is a snapshot of the node.
type NodeInfo struct {
	ID          NodeID
	StartedAt   time.Time  // when Start succeeded; zero before
	Processes   int        // running now
	Spawned     uint64     // since NewNode
	Exited      uint64     // since NewNode
	DeadLetters uint64     // since NewNode
	Links       []LinkInfo // ordered by peer name, outbound before inbound
}

// MailboxesInfo says how the processes of a node keep up with what they are
// sent.
type MailboxesInfo struct {
	Holding int // processes whose mailbox is not empty
	Queued  int // items in all their mailboxes
	// Deepest is the process with the most items queued, and Oldest the one
	// with the greatest Mailbox.OldestAge. Fullest is the one nearest its
	// WithMailboxLimit, of those with 10 items or more, or an OldestAge of
	// 100ms or more: a mailbox of one item is full whenever it has mail, if
	// only in passing. Of those alike it is the first by PID. Each is a
	// snapshot with the Depth and the OldestAge it was picked for, and zero if
	// no process was so.
	Deepest, Fullest, Oldest Info
}

// Mail is in passing while it is fewer items than manyItems, and the oldest
// younger than inPassing.
const (
	manyItems = 10
	inPassing = 100 * time.Millisecond
)

// Processes snapshots every process of this node, ordered by PID. Each is
// read as it runs, without waiting for it.
func (n *Node) Processes() []Info {
	n.mu.RLock()
	procs := n.procs.all()
	n.mu.RUnlock()
	slices.SortFunc(procs, func(a, b *proc) int { return cmp.Compare(a.pid.ID, b.pid.ID) }) // PIDs never change
	out := make([]Info, len(procs))
	for i, p := range procs {
		out[i] = p.info()
	}
	return out
}

// All ranges over the processes of this node that run as the range begins,
// ordered by PID. It snapshots each as it reaches it, as Process does, and
// leaves out one that has exited by then. So it holds no more than their IDs,
// however long the range takes, where Processes holds a snapshot of each.
func (n *Node) All() iter.Seq[Info] {
	return func(yield func(Info) bool) {
		n.mu.RLock()
		procs := n.procs.all()
		n.mu.RUnlock()
		ids := make([]uint64, len(procs)) // the range keeps these alone: procs would keep what exits meanwhile
		for i, p := range procs {
			ids[i] = p.pid.ID
		}
		slices.Sort(ids)
		for _, id := range ids {
			if p := n.procs.load(id); p != nil && !yield(p.info()) {
				return
			}
		}
	}
}

// Mailboxes looks at each mailbox of this node once, and snapshots no process
// but the three it names: it is for asking often, of a node of many.
func (n *Node) Mailboxes() MailboxesInfo {
	var info MailboxesInfo
	var deepest, fullest, oldest most
	now := time.Now()
	// No lock: a table replaced meanwhile still has the processes that ran as
	// this began, and the mailbox of one that has exited is empty.
	slots := *n.procs.slots.Load()
	for i := range slots {
		p := slots[i].Load()
		if p == nil || p == gone {
			continue
		}
		depth := p.mbox.len()
		if depth == 0 {
			continue
		}
		var age time.Duration
		if at := p.mbox.oldestStamp(); at != 0 { // it may have been taken since
			age = max(now.Sub(p.mbox.born)+1-time.Duration(at), 0) // a stamp is from 1 (mailbox.now)
		}
		info.Holding++
		info.Queued += depth
		seen := most{p: p, depth: depth, age: age}
		deepest.see(seen, float64(depth))
		oldest.see(seen, float64(age))
		if p.limit > 0 && (depth >= manyItems || age >= inPassing) {
			fullest.see(seen, float64(depth)/float64(p.limit))
		}
	}
	info.Deepest, info.Fullest, info.Oldest = deepest.info(), fullest.info(), oldest.info()
	return info
}

// most is the process seen that has the most of something, the first by PID
// of those with as much, and its mailbox then; its p is nil until one is seen.
type most struct {
	p     *proc
	depth int
	age   time.Duration
	much  float64
}

func (m *most) see(seen most, much float64) {
	if m.p == nil || much > m.much || much == m.much && seen.p.pid.ID < m.p.pid.ID { //nomutant:conditionals-boundary each PID is seen at most once
		*m = seen
		m.much = much
	}
}

// info is the process as it is now, even if it has exited, with its mailbox
// as it was seen.
func (m *most) info() Info {
	if m.p == nil {
		return Info{}
	}
	info := m.p.info()
	info.Mailbox.Depth, info.Mailbox.OldestAge = m.depth, m.age
	info.Mailbox.Peak = max(info.Mailbox.Peak, m.depth)
	return info
}

// Process snapshots one process of this node, without waiting for it, or
// reports false if there is none.
func (n *Node) Process(pid PID) (Info, bool) {
	p := n.local(pid)
	if p == nil {
		return Info{}, false
	}
	return p.info(), true
}

// Inspect asks a local process what it currently believes: a copy, the
// caller's own (I41), of the map its WithInspect function returns, both
// made on the process's own goroutine between two messages. A process busy
// in a handler answers when it next calls Receive; ctx bounds the wait, and
// the error then wraps ctx.Err(). A process that is gone, or exits before
// answering (its inspect function panicked), is ErrNoProc, and one asked to
// exit may be at once.
func (n *Node) Inspect(ctx context.Context, pid PID) (map[string]string, error) {
	p := n.local(pid)
	if p == nil {
		return nil, ErrNoProc
	}
	return p.inspectNow(ctx)
}

// Info snapshots the node.
func (n *Node) Info() NodeInfo {
	n.mu.Lock()
	info := NodeInfo{
		ID:          n.id,
		Processes:   n.procs.len,
		Spawned:     n.exited + uint64(n.procs.len),
		Exited:      n.exited,
		DeadLetters: n.deadLetters.Load(),
	}
	if s := n.started.Load(); s != 0 {
		info.StartedAt = time.Unix(0, s)
	}
	for name, p := range n.peers {
		if p.out != nil {
			li := p.out.info()
			li.Sessions = p.epochs
			info.Links = append(info.Links, li)
		}
		if r := n.backedOff(name); r != nil {
			info.Links = append(info.Links, LinkInfo{
				Peer: NodeID{Name: name}, Outbound: true, State: LinkDown,
				Reconnects: p.dials, LastError: r.why, RetryAt: r.at, Sessions: p.epochs,
			})
		}
		if p.in != nil {
			li := p.in.info()
			li.Sessions = p.epochs
			info.Links = append(info.Links, li)
		}
		n.prune(name)
	}
	n.mu.Unlock()
	// Each peer's outbound link was collected ahead of its inbound one, and
	// a stable sort by peer keeps them so.
	slices.SortStableFunc(info.Links, func(a, b LinkInfo) int { return cmp.Compare(a.Peer.Name, b.Peer.Name) })
	return info
}

func (p *proc) info() Info {
	p.mu.Lock()
	monitors, links, watchers, unanswered := len(p.monitors), len(p.links), len(p.watchers), len(p.open)
	inFlight, calls := p.calls.len, p.callInfos()
	p.mu.Unlock()
	info := Info{
		PID:           p.pid,
		Name:          p.name,
		Label:         p.label,
		Type:          p.typ,
		Parent:        p.parent,
		State:         p.stateNow(inFlight),
		StartedAt:     p.started,
		Received:      p.mbox.received(),
		Sent:          p.sent.Load(),
		CallsInFlight: uint32(inFlight),
		Calls:         calls,
		Unanswered:    unanswered,
		Monitors:      monitors,
		Links:         links,
		Watchers:      watchers,
		TrapExit:      p.trapExit.Load(),
	}
	info.Busy, info.BusyFor, _ = p.busyTimes()
	if t := p.lastMsg.Load(); t != nil {
		info.LastMessage = *t
	}
	info.Mailbox.Depth = p.mbox.len()
	info.Mailbox.Limit = int(p.limit)
	if at := p.mbox.oldestStamp(); at != 0 {
		info.Mailbox.OldestAge = time.Duration(p.mbox.now() - at)
	}
	// Peak is measured at batch swaps; a mailbox nobody is taking from has
	// its peak right now.
	info.Mailbox.Peak = max(int(p.mbox.peak.Load()), info.Mailbox.Depth)
	return info
}

// maxCallInfos bounds what a snapshot takes of a process.
const maxCallInfos = 16

// callInfos are Info.Calls. Under p.mu. When a call began is counted back
// from the clock now: p.started plus c.at would miss what the clock has been
// set by since, and the time the machine slept.
func (p *proc) callInfos() []CallInfo {
	if p.calls.len == 0 {
		return nil
	}
	now := time.Now()
	ran := now.Sub(p.started)
	out := make([]CallInfo, 0, min(p.calls.len, maxCallInfos))
	for c := p.calls.oldest; c != nil && len(out) < cap(out); c = c.newer {
		out = append(out, CallInfo{To: c.to, Name: c.name, Type: c.typ, Since: now.Add(time.Duration(c.at) - ran)})
	}
	return out
}
