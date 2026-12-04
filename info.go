package proc

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strconv"
	"time"
)

func itoa(v uint64) string { return strconv.FormatUint(v, 10) }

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
	Received      uint64 // items taken from the mailbox: messages, calls, Downs, Exiteds
	Sent          uint64 // messages and calls it sent, failed ones included, but not a call whose ctx was done already
	CallsInFlight uint32 // calls it is waiting on
	LastMessage   string // proto full name of the last body taken from the mailbox
	Monitors      int    // held by this process
	Links         int    // process links held by this one: whose exits end it, or reach it as an Exited
	Watchers      int    // processes monitoring or linked to this one
	TrapExit      bool   // see Process.SetTrapExit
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

// Processes snapshots every process of this node, ordered by PID. Each is
// read as it runs, without waiting for it.
func (n *Node) Processes() []Info {
	n.mu.RLock()
	procs := slices.Collect(maps.Values(n.procs))
	n.mu.RUnlock()
	slices.SortFunc(procs, func(a, b *proc) int { return cmp.Compare(a.pid.ID, b.pid.ID) }) // PIDs never change
	out := make([]Info, len(procs))
	for i, p := range procs {
		out[i] = p.info()
	}
	return out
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

// Inspect asks a local process what it currently believes: the map its
// WithInspect function returns, produced on the process's own goroutine
// between two messages. A process busy in a handler answers when it next
// calls Receive; ctx bounds the wait, and the error then wraps ctx.Err(). A
// process that is gone, or exits before answering (its inspect function
// panicked), is ErrNoProc, and one asked to exit may be at once.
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
		Processes:   len(n.procs),
		Spawned:     n.spawned.Load(),
		Exited:      n.exited.Load(),
		DeadLetters: n.deadLetters.Load(),
	}
	if s := n.started.Load(); s != 0 {
		info.StartedAt = time.Unix(0, s)
	}
	for _, l := range n.out {
		li := l.info()
		li.Sessions = n.epochs[l.peer.Name]
		info.Links = append(info.Links, li)
	}
	for peer := range n.backoff {
		if r := n.backedOff(peer); r != nil {
			info.Links = append(info.Links, LinkInfo{
				Peer: NodeID{Name: peer}, Outbound: true, State: LinkDown,
				Reconnects: n.dials[peer], LastError: r.why, RetryAt: r.at, Sessions: n.epochs[peer],
			})
		}
	}
	for _, l := range n.in {
		li := l.info()
		li.Sessions = n.epochs[l.peer.Name]
		info.Links = append(info.Links, li)
	}
	n.mu.Unlock()
	// Outbound links were collected first, so a stable sort by peer keeps
	// each peer's outbound link ahead of its inbound one.
	slices.SortStableFunc(info.Links, func(a, b LinkInfo) int { return cmp.Compare(a.Peer.Name, b.Peer.Name) })
	return info
}

func (p *proc) info() Info {
	p.mu.Lock()
	monitors, links, watchers := len(p.monitors), len(p.links), len(p.watchers)
	p.mu.Unlock()
	info := Info{
		PID:           p.pid,
		Name:          p.name,
		Label:         p.label,
		Type:          p.typ,
		Parent:        p.parent,
		State:         p.stateNow(),
		StartedAt:     p.started,
		Received:      p.received.Load(),
		Sent:          p.sent.Load(),
		CallsInFlight: uint32(p.callsInFlight.Load()),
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
		info.Mailbox.OldestAge = time.Since(time.Unix(0, at))
	}
	// Peak is measured at batch swaps; a mailbox nobody is taking from has
	// its peak right now.
	info.Mailbox.Peak = max(int(p.mbox.peak.Load()), info.Mailbox.Depth)
	return info
}
