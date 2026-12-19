# proc: design

`braid.services/proc` gives goroutines Erlang-style processes over gRPC. A
node is one gRPC service, `braid.proc.v1.Node`, on a `*grpc.Server` the
application owns, beside its other services. A process is a goroutine with
a typed mailbox, addressed by a PID or a name, and `Send`, `Call`,
`Monitor`, `Link` and `Exit` work the same whether the target runs in this
binary or on another node.

This is the model of the package: how each part works, and why it was
chosen over what Erlang/OTP, ergo, Proto.Actor, GoAkt, Hollywood and Akka
do; what was rejected; what is open.
[`INVARIANTS.md`](INVARIANTS.md) lists what the package promises, a
section each (`I01`, `I02`, ...), with where the code keeps it and the tests that
fail when it breaks; this document cites those IDs. [`spec/`](../spec/) is
the formal model of links and sessions. `CLAUDE.md` has the working detail
for a change, and [`CHANGES.md`](../CHANGES.md) what changed, release by
release.

## Contents

- [Principles](#principles)
- [The shape at a glance](#the-shape-at-a-glance)
- [Layout](#layout)
- [Identity](#identity): [incarnations](#nodes-and-incarnations),
  [PIDs and names](#pids-names-and-refs), [the fence](#incarnations-fence-links),
  [global names](#global-names)
- [Typed processes](#typed-processes)
- [Wire protocol](#wire-protocol): [envelopes](#one-service-one-method-flat-envelopes),
  [the handshake](#the-handshake), [streams](#one-stream-per-direction),
  [a peer going down](#a-peer-going-down),
  [sessions](#sessions-are-counted-on-both-ends), [`lastIn`](#two-links-of-one-session-lastin),
  [`settling`](#one-session-after-another-settling),
  [the fence never lifts](#the-fence-never-lifts),
  [backoff](#a-failed-dial-backs-off), [queues](#queues-are-per-peer-and-may-be-bounded),
  [stopping](#a-graceful-stop-flushes-first), [versions](#the-protocols-version)
- [Links, monitors and exits](#links-monitors-and-exits)
- [Delivery and errors](#delivery-and-errors)
- [Admission](#admission)
- [Discovery interfaces](#discovery-interfaces)
- [Observability](#observability)
- [proctest](#proctest)
- [How correctness is checked](#how-correctness-is-checked)
- [How speed is judged](#how-speed-is-judged)
- [What was rejected, and why](#what-was-rejected-and-why)
- [Open work](#open-work)

## Principles

| Principle | What it means |
|---|---|
| **The caller owns the infrastructure** | proc opens no listener, reads no environment and sets nothing of the program's (I25). The application brings its `*grpc.Server`, credentials, discovery, `slog` logger and lifecycle; proc registers one service on that server. |
| **Errors at construction, none in the hot path** | `NewNode` refuses a bad `Config`; a local `Send` allocates nothing and never panics (I19). |
| **Only what must be in the core is** | A thing stays in `proc` if peers must agree on it (the wire, the handshake), or it cannot be built outside on the public API, or almost every program needs it. Anything else is an extension outside this package, with a hook here if it needs one. |
| **The standard library, gRPC and protobuf** | Nothing else is required. Whatever needs another dependency (etcd, OpenTelemetry, PostgreSQL) is an extension behind an interface this package defines. |
| **Every promise is written down and checked** | Each is a section of `INVARIANTS.md` with a test that fails when the promise is broken on purpose; the fuzzers, two passes of mutation testing and a model checked with TLC check the rest (see [How correctness is checked](#how-correctness-is-checked)). |
| **Introspection is part of the API** | Snapshots come in a stable order, so a test asserts on them and a tool renders them: `Processes` by PID, `NodeInfo.Links` by peer name with the outbound link first, `Members` by name. |

## The shape at a glance

```go
node, err := proc.NewNode(proc.Config{
	Name:        "orders-1",
	Resolver:    resolver,           // a node name to the address its gRPC server listens on; unset knows no peer
	Admit:       admit,              // what a peer's credentials prove; proc.AdmitAll trusts the network; needed by a node with peers
	Membership:  membership,         // optional: which nodes are alive; proc.StaticMembership for a fixed set
	DialOptions: dialOptions,        // func(peer string) []grpc.DialOption: credentials, keepalive, interceptors
	Hooks:       hooks,              // optional: the one tap
})
node.Register(grpcServer) // mounts braid.proc.v1.Node
node.Start(ctx)           // watches the Membership
defer node.Stop(ctx)

// A typed process: it receives *orderspb.OrderMsg and nothing else.
addr, err := node.Spawn(func(p *proc.Process[*orderspb.OrderMsg]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err // asked to exit, or the node is stopping
		}
		if m.Down != nil {
			continue // a monitored process is gone
		}
		m.Reply(&orderspb.Reserved{}, nil)
	}
}, proc.WithName("reservations"))

// From the node, or from inside a process: the sender is the second argument.
err = addr.Send(ctx, node, &orderspb.OrderMsg{})                          // checked at compile time
resp, err := addr.Call[*orderspb.Reserved](ctx, node, &orderspb.OrderMsg{}) // the reply typed by R

// Inside a process: watch something on another node.
ref := p.Monitor(proc.Name{Node: "billing-2", Name: "ledger"})
```

## Layout

| Path | What it holds |
|---|---|
| `braid.services/proc` | the package: `Node`, `Process`, addresses, `Send`, `Call`, `Monitor`, `Link`, `Exit`, links between nodes, admission, discovery interfaces, `Hooks` and the snapshots |
| `proto/braid/proc/v1` | the wire: `proc.proto`; and `pid.proto`, a `PID` for an application's own messages; Go package `procv1` |
| `proctest` | clusters over bufconn: `New`, `Partition`, `Heal`, `Kill`, `Restart` |
| `internal/testpb` | the tests' messages, `braid.proc.test.v1` |
| `spec/` | the model of links and sessions, in Quint |
| `docs/` | this document and the invariant map |

The package's files, each one concern:

| File | What it holds |
|---|---|
| `node.go` | `Config`, `Node` and its lock order, its `phase` and the `teardown` channels Stop waits on, `NewNode`, `Start`, `Stop`, `Disconnect`, `Dial`, the registry, the node's `Exit` |
| `membership.go` | `Resolver`, `Membership` and their static forms, `Members`, and what a node does with the `Membership`'s events |
| `link.go` | `protoVersion` and the handshake's metadata keys, the outbound link and its writer, the inbound link and `serveLink`, which takes it in (`dialerOf`, `helloSession`, `installIn`, `putIn`) and reads it (`readFrames`) |
| `dial.go` | `getOut`, the backoff, `finishDial` (`overtook`, `putOut`), `dial` and `handshake` |
| `session.go` | `peerState`, what the node holds of each peer name; the fence (`stale`, `meet`), `supersede`, `admitOut` and `admitIn`, a link's loss either way, `settling`, a peer declared down, the link events |
| `send.go` | sends and exits, and the routing of answers (`routeOrCut`) |
| `dispatch.go` | what arrives: `deliver`, and `dispatch` of a peer's envelopes |
| `call.go` | calls both ways: a pending call, an open call, `Reply` |
| `watch.go` | monitors and links, their `Down`s and exit signals, `Wait` |
| `wire.go` | an envelope's limits and encoding, and the text that travels |
| `frame.go` | `frameIn`, what an inbound link reads each frame into, and the parser of its envelopes |
| `process.go` | `Process`, spawn options, `Spawn`, a process's run and its end |
| `mailbox.go` | `Msg`, `Receive`, and the busy clock |
| `addr.go` | `Addr[M]`, typed `Send` and `Call`, `Caller`, metadata |
| `pid.go` | `PID`, `NodeID`, `Name`, `Target`, `Ref`, `Down`, `Exited`, `Metadata`, reasons, the errors |
| `queue.go` | a process's queue (`mailbox`), the signals an inbound frame owes (`wakes`), and an outbound link's queue (`linkQueue`) |
| `admit.go` | `AdmitAll`, `Op`, `Policy` |
| `names.go` | `Global` and `Names` |
| `hooks.go` | `Hooks` and what they are given, and the node's lists of them by kind |
| `info.go` | the snapshots and their types, the pprof label keys |

`proctest` is part of the module on purpose: the best argument for network
transparency is that a three-node scenario, a node dying included, runs in a
plain `go test` with no sockets and no discovery service.

## Identity

```go
type PID    struct{ Node string; Incarnation uint64; ID uint64 }
type Name   struct{ Node, Name string }  // a process registered under Name on Node
type Global struct{ Name string }        // whichever process holds Name in the installation
type Ref    struct{ Node string; ID uint64 } // a monitor or link, unique per watching node
type NodeID struct{ Name string; Incarnation uint64 }
```

### Nodes and incarnations

A node has a name, which peers address it by, and an incarnation, which
tells one start of it from another. `Config.Incarnation` must grow with each
start. Left zero, it is the start time in Unix nanoseconds, or one more than
the last incarnation this program picked if the clock has not moved past it:
two nodes this program makes at the same instant, or inside a
`testing/synctest` bubble whose clock stands still, still get different
ones. The start time grows as long as the clocks of the hosts a node starts
on agree to within the time between two starts.

A PID carries its node's incarnation, so a PID from before a restart names
a different process: a node sends a peer only what is for the incarnation its
link reaches, and looks a process of its own up by incarnation and ID, so
one of an earlier incarnation is no process (I22). A watch of it gets
`Down{noproc}`, a call `ErrNoProc`, and a message is a dead letter, as the
call is, never delivered to a stranger. A reply to a call by an earlier incarnation of a
peer is dropped too, since the new incarnation reuses its refs. Erlang has creation numbers for the
same reason; Proto.Actor and GoAkt do not, and both have issues about stale
references after restarts.

### PIDs, names and refs

A PID is a plain comparable value that travels inside messages: `PID.Proto`
and `PIDFromProto` convert it to `braid.proc.v1.PID` for an application's
own protos. ID 0 is the node itself, the sender of what is sent from outside
any process (`Node.PID`).

A name is per node: `WithName` registers a process under it before it runs,
and holds it until the process exits; while another process holds it,
spawning fails with `ErrNameTaken`. A name must be valid UTF-8 and at most
16 KiB, so that it can travel (I20). A monitor or link placed by name, of a
process that does not exist or whose node cannot be reached, cannot say
which process it would have been: its `Down` has only the node in `PID`,
and `Name` says what was watched.

### Incarnations fence links

Two instances can hold one node name at once: one replaced but still
running after a partition heals, or two deploys given one name. If a link
from either replaced the other's, each would take its peers down for the
other for as long as both ran. So a node remembers, per peer name, the
newest incarnation it has seen, over a link or from `Membership`, and
refuses an older one (I09): an inbound link before its `Hello`, and a dial
that reaches one through a stale address. A newer incarnation's links
replace the older one's, which end with "restarted as incarnation N", and
its count of ended sessions is taken anew from the handshake, where it
counts its own from 0 (see [Sessions](#sessions-are-counted-on-both-ends)).

Nothing lifts the fence: not `Disconnect`, not `Membership` reporting the
newest incarnation gone. A node refuses an older incarnation of a peer for
as long as it runs. Why, at the cost of keeping per-peer state for the
node's life, is the subject of [The fence never lifts](#the-fence-never-lifts).
The fence covers proc's traffic only: an old instance can still write to a
database, which needs fencing of its own.

### Global names

`Global{Name}` is a target like a PID or a `Name`: whichever process holds
the name, wherever it runs. The sender's node resolves it through
`Config.Names`, an interface with one method:

```go
Names interface{ Lookup(name string) (PID, bool) } // in Config
```

and the message goes to the PID it finds, as if addressed by it. Nothing on
the wire changes, and every API that takes a `Target` takes a `Global`:
a process's `SendTo`, `Monitor`, `Link`, `Unlink` and `Exit`, the node's
`Exit` and `Wait`, and `AddrOf`, whose address sends and calls by the
name. A name no one holds, or a node without `Names`, is a process that
does not exist: a call fails with `ErrNoProc`, a monitor gets
`Down{noproc}`, a link ends its linker with `noproc` (or gives it an
`Exited`), and a message is a dead letter. `Lookup` must not block, since a
process's `SendTo`, which resolves through it, takes no ctx.

What stays in the core is the target, because three things need `Addr`'s
internals:

- **An address of a `Global` stays one.** `Addr[M]` keeps the global name
  and resolves it at each send, as a plain value (`dest`) with no
  allocation. A `Target` opened to extensions would have to resolve once,
  when the address is made, or `Addr` would hold the interface and box it
  on every send.
- **`Down.Name` and `Exited.Name`** carry the global name a monitor or a
  link was placed by, `noconnection` included.
- **`Unlink` by a global name** takes back every link placed by it,
  whichever process it led to, since the name may have moved on since.

Claims, the stores that keep names, and losing a name are not the core's:
they are an extension's, built on `Node.Wait` (release on exit) and `Exit`
(end the holder on loss). A store that
`Lookup` reads lags the truth by however the store is kept, so a send just
after a holder moved may reach the old one: `noproc` once it has exited,
`noconnection` if its node is gone, both of which at-most-once delivery
allows. A monitor follows the process it found, not the name.

## Typed processes

The type of a process's messages lives on its **address**, so it survives
the network boundary and every send is checked by the compiler:

```go
type Addr[M proto.Message] struct{ /* a PID, a Name or a Global, and the type M */ }

func (n *Node) Spawn[M proto.Message](fn func(*Process[M]) error, opts ...SpawnOption) (Addr[M], error)
func Named[M proto.Message](node, name string) Addr[M] // checked on delivery
func AddrOf[M proto.Message](t Target) Addr[M]         // a PID, a Name or a Global, typed
func (a Addr[M]) Send(ctx context.Context, from Caller, m M) error
func (a Addr[M]) Call[R proto.Message](ctx context.Context, from Caller, req M) (R, error)

func (p *Process[M]) Receive() (Msg[M], error)
func (p *Process[M]) ReceiveTimeout(d time.Duration) (Msg[M], error)
func (p *Process[M]) TrimMailbox() bool
func (p *Process[M]) SendTo(to Target, m proto.Message) error          // untyped; no ctx
func (p *Process[M]) Monitor(to Target) Ref
func (p *Process[M]) Demonitor(ref Ref)
func (p *Process[M]) Link(to Target)           // one way: to's exit ends p
func (p *Process[M]) Unlink(to Target)
func (p *Process[M]) SetTrapExit(trap bool)    // links' exits arrive as messages
func (p *Process[M]) Exit(to Target, reason string) error
func (p *Process[M]) Spawn[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], error)
func (p *Process[M]) SpawnMonitor[N proto.Message](fn func(*Process[N]) error, opts ...SpawnOption) (Addr[N], Ref, error)
// and PID, Addr, Node, Parent, Context, Log

type Msg[M proto.Message] struct {
	From     PID
	Body     M       // zero when Down or Exited is set
	Down     *Down   // a monitored process is gone
	Exited   *Exited // a linked process is gone, if the process traps exits
	Metadata Metadata
}
func (m Msg[M]) IsCall() bool
func (m Msg[M]) Reply(resp proto.Message, err error) error // once; may wait, from any goroutine
// Context carries the message's metadata and sender, and ends at the caller's deadline
func (m Msg[M]) Context(parent context.Context) (context.Context, context.CancelFunc)

func Self(ctx context.Context) *Process[proto.Message] // the process of a Process.Context, or of a Msg.Context over it
func Sender(ctx context.Context) PID                    // the sender of the message of a Msg.Context
```

**A context names its process and its message.** A process's `Context`
carries the process, and `Msg.Context` the message's sender and metadata,
so code handed only a `ctx` still reaches them: `Self(ctx)` and
`Sender(ctx)`. That is what lets braid.services/actor hand a handler `ctx`
and the request, as a gRPC method is handed, and nothing of proc's. `Self`
is an untyped view of the process, `Process[M]` being one pointer, so it
needs no type of its own and is a `Caller`; of a context of no process it
is nil, and a nil `*Process` sends nothing: its send or call fails, where
a typed nil in the interface would panic. `Msg.Context` is one
allocation, a context of proc's own that holds the sender and the merged
metadata (I42); the node's `OnContext` hooks run on it, before a call's
deadline, which is how a tracer puts the span handling the message in.

`M` is whichever fits: a generated `oneof` wrapper (one contract per
process), a marker interface of the application's that several generated
types implement, or `proto.Message`, the untyped process.

**The address sends, and takes the sender.** Every send and call goes
through an address, whose `M` fixes the type, so there is one way to write
each: an untyped target, a `Msg`'s `From` say, is typed first,
`AddrOf[proto.Message](to).Send(ctx, n, m)`. The one exception is a
process's `SendTo`, which takes no ctx: a handler's reply to `m.From`,
which waits for a dial as long as `DialTimeout` allows. `Addr.Send` and
`Addr.Call` take the sender as a `Caller`, the `*Node` or a `*Process`: an
interface cannot declare a generic method, so the address calls, and
`Caller` has one unexported method, so only this package implements it. Who sends matters: a process's send carries the
metadata of the message it is handling, and its call shows it waiting on a
reply. A contract package writes its protocol as methods on an address type
of its own, so each operation's reply type is named once:

```go
type StockAddr struct{ proc.Addr[*Command] }

func (s StockAddr) Reserve(ctx context.Context, from proc.Caller, r *Reserve) (*Reserved, error) {
	return s.Call[*Reserved](ctx, from, &Command{Op: &Command_Reserve{Reserve: r}})
}
```

**Types do not cross the wire.** `Process[M]` is a typed view of one
untyped implementation, so the untyped process is `Process[proto.Message]`.
A sender can address `Named[*A]` at a process that is `Process[*B]`; the
receiving node checks the decoded body against `M`, and a mismatch is a dead
letter with reason `type`, a call of one `ErrType`, never a panic in the
process (I14). The check runs for local sends too: the address `Spawn`
returned always passes, and a `Named` or `AddrOf` of the wrong type, or an
untyped `SendTo`, is a dead letter on the same node. A reply of another type
than the caller's `R` is `ErrType` as well.

**Local sends pass the pointer.** A message sent to a process of the same
node is the same value the sender holds: a sender that would mutate it
after sending clones it first (`proto.Clone`). Erlang copies; Go's
protobuf messages are pointers, and a copy per local send is a cost few
programs want.

**`Down` and `Exited` arrive through the same `Receive`**, in order with
messages, so "a process's last message is seen before its `Down`" (I02)
holds for typed processes too.

**`Receive` and `TrimMailbox` belong to the process's goroutine.** Other goroutines may send
and call as the process, and use its PID, address, node, context and
logger; a message's `Reply` works from anywhere, and a call may be answered
later, after the handler returned. A send from another goroutine inherits
the metadata of whatever message the process handles at that moment, so a
goroutine that feeds a process sends to it as the node.

**Mailboxes are unbounded by default**, the Erlang choice: a delivery that
waited for room would stall every process behind it on the shared link. A
process that cannot shed load itself is spawned `WithMailboxLimit(n)`: while
its mailbox holds n items, a message to it is a dead letter with reason
`mailbox full` and a call fails with `ErrMailboxFull`, never handled, so it
is safe to make again. `Down`s and `Exited`s always get in, and count (I16),
or a monitor would not fire. A refused send is not an error, since `Send`'s
error only ever means the message could not leave its node; a sender that
must know calls. On the wire a full mailbox is a status of its own,
`STATUS_MAILBOX_FULL`. A handler that passes a downstream `ErrMailboxFull`
on as its own error answers a `RemoteError`, which matches `ErrMailboxFull`
by its text and may have been handled.

**Metadata rides with every message and call** (`Envelope.metadata`):
trace context, a tenant, whatever the application's interceptors would
carry, unchanged by proc. A process's sends and calls carry the metadata of
the message it is handling, with what the call's ctx adds (`WithMetadata`)
merged over it, so a chain of processes propagates it without every message
type carrying a field and every handler copying it. A process that forwards
what it received earlier, with the metadata that came with it, sends with
`WithOnlyMetadata`, whose metadata is merged over nothing: what it inherits
belongs to the message it handles now, and would add keys the forwarded
message never had. `Hooks.OnSend` and `OnReceive` may rewrite it. Replies
carry none.

**Exit reasons:** `normal` for a function that returned nil, the error's
text for one that returned an error, `panic: …` for a panic (logged with its
stack), `goexit` for one that called `runtime.Goexit` (`t.FailNow`, say),
`shutdown` for one that returned the error `Receive` gave it as its node
stopped, the reason given to `Exit` whatever the function returned, and a
linked target's reason, `noproc` and `noconnection` included.

### Watching a process a call returns

Locally, `SpawnMonitor` places its monitor in the critical section that
admits the child, so no exit is missed however soon it comes. Across nodes
there is no such option: a process that wants to watch a process a remote
call starts, or names, makes the call, then monitors it or links to it. If
that process exited in between, the monitor gets `Down{noproc}`, the
answer for a process that does not exist, and the link ends its linker
with `noproc`, so a caller cannot tell a process that started and ended
from one that never ran. A supervisor on the child's own node has no such
gap, and is where restarts belong.

## Wire protocol

### One service, one method, flat envelopes

```proto
service Node { rpc Link(stream Frame) returns (stream Hello); }

message Frame {                                      // everything queued since the last write
  repeated Envelope envelopes = 1;
  repeated string body_types = 2;                    // the body types new to the link
}

message Envelope {                                   // one flat message, decoded cheaply
  Kind kind = 1;                                     // send, call, reply, monitor, demonitor, down, exit
  Status status = 2;                                 // a reply's; none if the call was answered
  uint64 from_id = 3;                                // on the node that opened the link, where the peer cannot know it
  uint64 to_id = 4; string to_name = 5;              // on the node that accepted it; a reply sends neither
  uint64 ref = 6; string reason = 7;
  uint32 body_type = 8; bytes body = 9;              // the message's type, by its number on the link, and its encoding
  int64 timeout_nanos = 10;                          // a call's time left, not its deadline
  map<string, string> metadata = 11;                 // trace context, tenant ...
}

message Hello { string node = 1; uint64 incarnation = 2; uint64 session = 3; }

// Status: OK, ERROR (the handler's error, in reason), NOPROC, TYPE, MAILBOX_FULL.
```

What an envelope carries, and why:

- **A frame per write.** A link's writer sends everything queued since its
  last write as one gRPC message, split at 1 MiB or `Config.MaxMessageSize`,
  whichever is less, or at 16,384 envelopes, as many as the pools keep
  (below); an envelope larger than that goes alone. Under load many envelopes
  share gRPC's per-message cost; at low load a frame holds one envelope and
  nothing waits. The writer's encoder sizes each envelope as it will write it,
  its body type's name counted the first time the link carries it, to split
  the batch, and the codec writes the frame as the encoder sized it. A message
  is checked as it is sent, against `Config.MaxMessageSize` less
  `frameOverhead` (32 bytes), which bounds what the wire adds to its protobuf
  size (below).
- **A body type goes once a link.** A frame names in `body_types` the types
  the link has not carried before, the link numbers them from 1 in that order,
  and an envelope gives its body's number (`body_type`). Both ends keep the
  numbers as long as the link is up: the writer, which alone numbers them, in
  its `frameEncoder`, and the reader in its `frameIn`. So a frame is read
  after those before it, and one that does not reach the peer, as an
  interceptor may keep it, can end the link, but never has a body read as
  another type: a frame that names a type has a body of it, whose number is
  then past those the peer gave out. A peer that names types without end loses
  its link once their names pass 4 MiB (`maxTypeBytes`), each counted with 32
  bytes of its own: tens of thousands of types, and a new link starts over.
  Process names and metadata keys are not numbered: an application makes them
  up as it runs, so a table of them would need a bound and something to leave
  out.
- **A frame is written by hand.** The dialer's codec (`frameCodec`) writes a
  frame as protobuf does, only quicker (`frameEncoder`): each envelope is
  sized once, to split the batch, and written as `encode` and `wire` built
  it, its text UTF-8. A link's queue holds each envelope with its type's
  name (`outEnv`), for which the encoder gives it a number. gRPC may read a
  frame after `Send` returns, so a frame's lists are its own. The queue's
  own buffers hold no frame's list, so the writer and the producers pass two
  of them back and forth (`linkQueue.recycle`).
- **A frame is read as its bytes.** The inbound reader receives each frame
  into a `frameIn`, whose protobuf methods, which gRPC's codec unmarshals
  through, copy the frame's encoding into a buffer rather than decode a
  `Frame`. The reader parses the envelopes into structs, each body aliasing
  the buffer until it is dispatched, and finds each body's type by its number:
  a message to a PID, of a type the link has carried and with no metadata,
  costs no allocation until its body is decoded. It parses the whole frame
  before it dispatches any of it, and refuses what `proto.Unmarshal` refuses
  and a `body_type` the link has not named, so a frame that does not decode is
  not dispatched at all (I45). Once the frame is dispatched, the buffer and
  the structs go back to a pool (`framePool`) that the collector empties, so a
  busy link reuses them and an idle one holds none; ones a frame grew past 4
  MiB, or that held more than 16,384 envelopes, more than a frame of the
  writer's, are not kept. The reader reuses the `frameIn` for the next frame
  and empties it once the `RecvMsg` that received it has returned and the
  frame is dispatched, so a handler that keeps a frame keeps a copy
  (`proto.Clone` makes a `Frame`), as gRPC asks of a stats handler's payload.
- **A frame is read-only to interceptors.** A stream interceptor or a stats
  handler may read a link's frames, not change them: changing what is on the
  wire is not the package's to offer. On the dialer, the codec writes only the
  list of envelopes its encoder built a frame of last, and that once, as the
  peer would number the types of a second copy again. It refuses any other
  list, or one appended to, which ends the link as a write that failed. It
  writes each envelope under the length the encoder gave it, and refuses the
  frame as well once an envelope turns out another size or body type, or its
  `body_types` another size (`encode`), so a frame goes out readable as the
  encoder sized it; an envelope changed in any other way, or another of its
  size and type in its slot, is written as it is. The encoder forgets a frame
  once `Send` returns, so one that an interceptor forwards after its own
  `SendMsg` returned is refused too. On the server, a frame read through
  reflection is its bytes decoded once into a `Frame`; `proto.Size` and
  `proto.Marshal` read the bytes as they arrived, and the bytes are what is
  dispatched, whatever reflection changed. A frame the server's codec fills
  through reflection rather than unmarshal through its protobuf methods, as
  gRPC's codec does, ends the link, undispatched; protobuf-go's `protoreflect`
  build tag makes gRPC's codec such a one.
- **No nodes, only IDs.** Every envelope on a link goes from a process of the
  node that opened it to one of the node that accepted it, and a link joins
  one incarnation of each, which the handshake told both. So a PID travels as
  its ID, and the reader fills in the rest: a send of a 4-byte message to a
  PID from a process takes 14 bytes, in a frame of many or alone, once the
  link has carried its type. What is for another incarnation of the peer than
  the one a link reaches does not go on it (`outLink.reaches`, I22), as the
  process with that ID there, or the call with that ref, would take it for its
  own. One of an earlier incarnation is gone, so the sending node answers as
  the peer would: a message or a call is a dead letter, the call failing with
  `ErrNoProc`, a watch fires with `noproc`, and a reply, a `Down` or an exit
  is dropped. One of a later incarnation may be running, on a node this link
  does not reach: a message or a call to it fails with `ErrNoConnection`,
  unsent, and a watch fires with `noconnection`, until a link to that
  incarnation replaces this one. A `Down` for a name no process holds has ID
  0, and names the node alone.
- **Bodies are `proto.Message`**, sent as their type and their encoding, and
  decoded through protobuf's global registry: generated types register
  themselves, so there is no registration step. An inbound link looks a type
  up for the first body of it, and again for each until this binary registers
  it, and hands it with each envelope to dispatch. A message whose body's type
  the receiver does not know, or that does not decode, is a dead letter with
  reason `type`; a call of one is answered `STATUS_TYPE`, which its caller
  gets as `ErrType`.
- **Calls ride the same link**, matched by `ref`, never as separate unary
  RPCs, so they cannot overtake or be overtaken by messages from the same
  sender.
- **A call carries its caller's time left**, as gRPC's `grpc-timeout` does,
  not its deadline, so clocks need not agree: counted again on arrival, the
  callee's deadline is the caller's or a little later. It is taken once the
  link is known, at least 1 ns for a deadline that just passed. The callee
  sees it as the deadline of `Msg.Context`'s context over a parent with
  none, which ends then. It is not applied
  to the callee's own sends and calls, as metadata is; cancellation does not
  travel, only the deadline.
- **A field says what the peer cannot know.** An envelope carries what its
  receiver reads and has no other way to learn, and what is true of most is
  the value that takes no bytes: a message has no kind (`KIND_SEND` is 0), and
  an answered call no status (`STATUS_OK` is 0). A reply names neither
  process, since its call is found by its `ref`; a `Down` names the process
  that ended only to a watch placed on a name, as whoever watches a PID knows
  whom, and a demonitor not who watched. A full mailbox has its own status
  rather than a reason the receiver had to compare. `message PID`, in a file
  of its own (`pid.proto`), is for applications' and extensions' own messages;
  the node protocol never sends it.

### The handshake

The dialer opens the `Link` stream with its identity in the request
metadata: `braid-node`, `braid-incarnation`, `braid-version` and
`braid-session` (its count of ended sessions with the server, see
[Sessions](#sessions-are-counted-on-both-ends)). The server judges it before
it answers, in this order:

| Check | Refused with |
|---|---|
| the protocol version is this node's | `FailedPrecondition` |
| the name is not empty, not the server's own, printable ASCII with no space at either end, and at most 16 KiB | `InvalidArgument` |
| the session count is at most `MaxUint64/2`, which no node reaches | `InvalidArgument` |
| `Config.Admit` admits it, and gives the `Policy` for the link | `PermissionDenied` |
| it is not an incarnation older than the newest the server has seen (I09) | `FailedPrecondition` |

Then the server sends its one message, a `Hello`: its name, its
incarnation, and the larger of its own count of ended sessions and the
dialer's, its own taken as 0 for an incarnation it has not met before. After
that it only reads. The dialer checks that the `Hello` names the node it
dialed, with a count no larger than `MaxUint64/2`; of the version it needs
no word, as a server of another has refused it. It takes
the server's word for its name: that the server is that node is for the
dial's credentials (see [Admission](#admission)).

### Nothing goes on a link that its peer would refuse

A peer ends a link that sends it a frame past its server's
`grpc.MaxRecvMsgSize`, or one that does not decode, and with it every call
and monitor on the link, for one message no one else sent. So everything is
checked before it is queued, where its sender can be told (I20):

| What | Rule |
|---|---|
| a message or a call | one that encodes, metadata included, larger than `Config.MaxMessageSize` (4 MiB by default, gRPC's own, at least 64 KiB) less the 32 bytes its frame may add fails with `ErrTooLarge`; metadata that is not valid UTF-8 fails to encode. Neither is sent. Local sends are not limited |
| a reply | cannot be refused, or a caller would wait for ever: one that does not encode or fit reaches the caller as that error (`ErrTooLarge`, which `Reply` returns too) |
| an exit reason, a handler's error | travels cut to 16 KiB, its invalid UTF-8 replaced |
| a process name | one that could not travel is refused by `WithName`, so no process holds it; nothing addressed to it is sent: the sending node answers as for a process that does not exist, never as for another one |
| a node name, a member's text | a node name is printable ASCII, the only text gRPC metadata carries, with no space at either end, which HTTP/2 forbids, and at most 16 KiB: `NewNode` refuses another, a peer whose name is not gets no link, and a member whose name is not, or whose metadata cannot travel, is not listed in `Members` |

The limit is what this node sends, which every peer's server must take;
nothing tells a node its peers' limits, so a larger one is raised on every
server before it is raised in any config.

### One stream per direction

A node sends to a peer over the stream it opened (`outLink`), and receives
over the one the peer opened (`inLink`). Two client streams, one each way,
avoid the race two nodes dialing one bidirectional stream at once would
have, and everything between two nodes, messages, calls, replies and
`Down`s, travels on one of them in order: that is what gives Erlang's
guarantee that a process's last message arrives before its `Down` (I01,
I02).

```mermaid
sequenceDiagram
    participant A as node a
    participant B as node b
    A->>B: open Link (braid-node, braid-incarnation, braid-version, braid-session)
    Note over B: checks version, name and count, Admit refuses or gives the Policy, and an older incarnation of a is refused
    B-->>A: Hello (node, incarnation, sessions ended)
    Note over A: node, count: which session this link belongs to
    Note over B: the link goes in once no change to a's links is under way (settling)
    Note over A,B: a sends to b on this stream
    B->>A: open Link the other way, on b's first send to a
    Note over A,B: OnLinkUp on each node once its first link with the other, either way, is in
```

The goroutine reading an inbound stream dispatches each frame itself,
holding a per-link lock while it dispatches and while the link closes, so
nothing from a closed link is dispatched after its `Down{noconnection}`
(I03).

### A call

```mermaid
sequenceDiagram
    participant P as process p on a
    participant A as node a
    participant B as node b
    participant Q as process q on b
    P->>A: Call(ctx, q, req)
    Note over A: encode and check the size, dial b if there is no link, then record pending[ref]
    A->>B: CALL ref, timeout_nanos = time left, metadata
    Note over B: the link's Policy judges by q's name, then the body is decoded and checked against M
    B->>Q: queued: Msg with Body, Metadata and the deadline
    Q->>B: Reply(resp, err), now or later
    B->>A: REPLY ref: OK or ERROR, or NOPROC, TYPE, MAILBOX_FULL answered by the node
    A->>P: resp, or RemoteError, ErrNoProc, ErrType, ErrMailboxFull
    Note over P,A: ctx done first: ctx.Err(), and the call may have been handled
```

A call is answered once, with the answer to its own request or an error
(I30): its ref keys the caller's pending call and the callee's open calls,
and whichever answer takes it first is the only one; a reply from a peer
the call did not go to takes nothing.

### A peer going down

The two directions are independent streams, so an envelope the peer sent
can still be in flight on the inbound stream when the outbound one fails.
A peer is declared down only once the stream *from* it has ended and
everything it sent has been dispatched, in order, or when there is none
(I07). An outbound failure alone drops that link, and the next send dials
again.

```mermaid
sequenceDiagram
    participant A as node a
    participant B as node b
    Note over B: b crashes, or the network between them breaks
    A--xB: a's stream to b fails
    Note over A: outLost: the outbound link is dropped, and the next send dials again
    B--xA: the stream b opened to a ends, after everything it carried
    Note over A: inLost: b is declared down, the session with it ends
    Note over A: monitors across the links fire Down(noconnection), links exit their processes, calls fail with ErrNoConnection, OnLinkDown(b)
    Note over A: settled: a new link with b, either way, may now go in
```

Declaring the peer down ends the session with it: pending calls to it fail
with a `LinkError` that matches `ErrNoConnection`, monitors of its processes
fire `Down{noconnection}`, links to them end their linkers with
`noconnection` (or give them an `Exited`), and the watches its processes
held on this node's are dropped.

### Sessions are counted on both ends

A peer learns that this node declared it down when its links from this node
end. It does not when it had none, or when a dial of its own was under way,
whose `Hello` this node sent before it declared the peer down: that link
comes up in a session this node has ended, and the peer would send a `Down`
on it that this node never reads, or wait for one from a watch this node no
longer holds, for good. Without the counts, that `Down` is lost: the
model's `noCounts` breaks `NoLostDown` in 13 steps.

So each node counts, per peer, the sessions with it that ended (`epochs`),
one more each time it declares the peer down, and each link says how many:
the dialer in its metadata, the server in its `Hello`, the larger of its
count and the dialer's.

```mermaid
sequenceDiagram
    participant B as node b (dialer)
    participant A as node a (server)
    Note over A: a declared b down: a counts 1 session with b ended
    B->>A: open Link, braid-session: 0
    A-->>B: Hello, session: max(1, 0) = 1
    Note over B: 1 is more than b's own 0: b ends the session it thought current, and takes 1
    Note over A,B: the link belongs to session 1 on both ends
```

A node that hears a larger count than its own ends the session it thought
was current and *takes* the count, without counting one more, so the two
agree (I08; the model's `Agreement`). The `Hello` is never smaller than
what the dialer sent, so a dialer that finds it smaller than its own count
*now* dialed in a session it has ended since: it drops the link without
backing off, since the dial did not fail, and a send that joined that dial
dials once more. A server takes its own count as 0 for an incarnation
newer than any it has met, so a new incarnation's first `Hello` carries the
dialer's count; a restarted peer's count is taken as it comes (0 from one
that has met this node in no session), never reset, and `Membership`
reporting the new incarnation up sets this node's count to 0 too. `LinkInfo.Sessions` shows the
count: one that keeps growing is a peer whose links keep breaking.

**The counts are bounded.** A count taken from a peer is counted on from,
so a peer that sent `MaxUint64` would make the next session end wrap the
count to 0, and the two ends would compare their counts the wrong way
round. No node counts anywhere near it, so a handshake that counts more than
`MaxUint64/2`, the dialer's or the `Hello`'s, is refused as malformed.

### Two links of one session: `lastIn`

The count does not order two links of one session: a dialer whose outbound
link broke while its inbound one lived dials again with the same count, and
one whose link the server held between its `Hello` and going in may have
given that link up, and dialed the next, meanwhile. So the server numbers
each inbound link as its `Hello` goes out, and refuses one that would go in
after a link numbered later from the same incarnation went in (I06):

- The peer read the refused link's `Hello` and gave it up before dialing
  the later one, which carries what was sent after everything it carries.
  Let in, it would end the later link's session and deliver its messages
  after newer ones: the model's `noLastIn` breaks `InOrder` in 16 steps.
- Refused, what it carries is never read. If the server's count has grown
  past the one the refused link's `Hello` named, that session has ended on
  both ends, and the peer failed what it sent on it. Otherwise the peer may
  still wait on it, so the server ends the session as if the link had
  broken: the peer's calls on it fail and its monitors fire, at the cost of
  a session ended for nothing when the peer sent nothing on it.

### One session after another: `settling`

A change to a peer's links decided under the node's lock is counted in
`settling` until it is carried out: a teardown until the peer is declared
down, a new inbound link until its session's start is announced. Every
outbound link a teardown or its own break drops is counted apart
(`closing`) until it is closed and its writer has reported what it could
not write: `Stop` waits for that, and no new link does. A new link,
either way, waits until none is under way: `admitIn` before an inbound
link goes in, `admitOut` before a dial's link does (I04). So nothing the new
session carries overtakes the old session's `Down`s, and the old session's
end fails nothing that went on the new one: `nodeDown` matches by peer name,
and without the wait it would drop the watcher a new monitor had just put on
the new link (the model's `noSettling` breaks `NoLostDown` in 12 steps).
Every count has its settle, even if a hook panics (I05), or the peer's next
link would wait for ever. `Stop` waits for every count to settle, so a
session's end under way when it began has run its hooks when it returns
(I11).

For the same reason a call or a watch of a peer's process is recorded only
once `getOut` has returned the link it goes on (I10): a session that ends
while it waits for a dial is not the one it went on, and that session's end
must neither fail nor fire it.

### The fence never lifts

A node that forgets the newest incarnation of a peer on `Disconnect`, or
when `Membership` reports it gone, lets an older one link again: an
operator's way to let a node with a lower incarnation back in, which
floatdrop/grpcproc v0.17.0 had. The formal model found that this loses a
`Down`, and the path was then confirmed in Go:

1. An inbound link from A waits in `admitIn` on B for `settling`, its
   `Hello` sent; its staleness was judged before the wait.
2. B calls `Disconnect(A)`: it takes the links, counts one more ended
   session, and forgets A's `newest`.
3. The held link resumes. `supersede` judges it again, and with A's `newest`
   gone it takes A's incarnation for a restart, so it takes A's count as it
   comes: the session `Disconnect` ended is forgotten.
4. B dials A again at that count. A sees no ended session, and keeps as its
   outbound link one whose server end B closed.
5. A `Down` for B's new monitor goes out on that link and is lost: the
   monitor never fires (I21).

The two counts agree throughout, on a count that forgot a session. The fixes
tried in the model show what the bug is:

- **Refusing a link held across the lift**, with or without ending the
  session its `Hello` named, closes that trace and opens others: TLC finds
  `NoStaleOut` broken in 9 steps and `NoLostDown` in 12, through a
  `Disconnect` with no link in place. A late link from a dead incarnation
  judged after the lift, and `Membership`'s lift with a dial under way, lose
  a `Down` with no refusal involved.
- **The cause they share:** after a lift any incarnation is judged
  "restarted", and its count is taken as it comes, so the count goes back
  and forgets a session that ended.
- **Keeping the fence** on `Disconnect` holds every property of the
  model over the whole three-link space. `Membership`'s lift has the same
  hole: the two ways of keeping it lose a `Down` in 12 and 16 steps, each
  through a report that a live incarnation is gone, which a lease that
  expires during a partition gives. Keeping the fence there too holds
  every property.

So nothing lifts the fence (I09; the model's `Fenced`, and `forgetNewest`, a
`Disconnect` that forgets `newest`, breaks `NoLostDown` in 17 steps).
`Membership` reporting the newest incarnation gone drops its links and keeps
it; an older incarnation reported up is ignored, and not listed in
`Members`, since nothing could link with it.

What it costs:

- **A node that restarts with a lower incarnation is refused** by every peer
  that saw the newer one, until those peers restart: a clock stepped back,
  an instance brought back that started earlier, a random or hashed
  `Config.Incarnation` that came out lower. Its dials fail with
  `FailedPrecondition`, and its peers' dials to it are refused when they
  reach it. `Config.Incarnation` must grow, as its documentation always
  said.
- **Per-peer state is kept for the node's life.** `newest`, `epochs`,
  `lastIn` and the reconnect count are kept for every peer name a node
  meets: 180 to 275 bytes a name, measured over 10^3 to 10^6 names. Where
  names change with each start, a long-lived node beside an autoscaled
  deployment that starts 1,000 nodes a day keeps about 0.25 MB more a day.
  Forgetting a quiet name would lift part of the fence, so it waits for the
  model (see [Open work](#open-work)).

### Dispatch never waits for a dial

The goroutine reading a link dispatches each frame itself (I12). The
answers dispatch makes itself, no such process or wrong type, to a peer
this node has no link to yet are queued on the dial and written first, in
order, once its link is up; a dial that fails cuts the links they answer.
Were dispatch to wait for the dial, closing the link it reads, as `Stop` and
`Disconnect` do, would wait for the dial too.

### A frame wakes each process once

The reader queues a frame's messages and calls without signalling their
processes, and signals each it queued to once the whole frame is
dispatched (`wakes`). A process that keeps up with its link has parked
again by the next message, and waking it for each one cost the reader more
than dispatching did under macOS: on an M3 Max a remote flood took 176 ns
a message rather than 247 over in-memory connections, and 166 rather than
260 over loopback TCP. Under Linux, in a container on the same machine,
where a wake costs less, a flood took as long either way, and over TCP a
message sent while 16 or 256 were on their way took 5 and 11% less. The
price is that a frame's first message waits for the rest of it: about
half a millisecond for a frame of 16,384 envelopes, the most a writer puts
in one. Under macOS, with 16 messages in flight over in-memory
connections, a message took 765 ns rather than 680; over TCP, and under
Linux, as long. A frame of one envelope, as a call or a message at low
load travels, waits for nothing. Measured again, 8 rounds each,
signalling each message at once moved no median, 99th or 99.9th
percentile of `Latency` over TCP, a burst of 1, 16 or 256 every 100µs,
under either OS. Under Linux a stream 256 ahead over in-memory
connections took 6% longer; under macOS a remote flood took 43% longer,
and a stream 16 ahead 11% less. Local sends, the `Down`s and exits a link
carries, and a process whose mailbox is bounded are signalled at once: a
bounded process drains while the frame is dispatched, rather than refuse
what the frame brings past its limit.

### What cannot go cuts the peer's link

A peer waits for replies and `Down`s over its own link to this node, which
stays up when this node cannot reach it back, so it would never learn that
one was lost: a call that never returns, a monitor that never fires. So a
reply or a `Down` that cannot be routed ends the link its request came by,
with a status that says this node cannot reach the peer back (I13): the
peer sees this node as unreachable, as Erlang's single connection would,
and its calls fail and its monitors fire. The link cut is the one the call
or the watch came by, which each remembers (`via`): one that has replaced
it since belongs to a session that is owed nothing.

A watch of a peer's process that gets no link to the peer, its dial failing,
backed off or overtaken by its session's end, fires `noconnection` at once
on this node alone: the peer, whose link to this node stays up, keeps its
own watches of this node's processes, and they never fire. A process that
took the `Down` as the peer's process gone (a pubsub topic dropping a
subscriber) then leaves it waiting for good. So such a watch cuts the peer's
link to this node too (I38): the one current as `getOut` fails, even if it
came in during the dial. An answer is owed to its request's session; a watch
belongs to the session it would go on, as one that waits out a session's end
goes on the next (`getOut`); so, even after a dial overtaken twice, a
watch's `noconnection` comes with the end of the session current then, at
both ends. A watch whose link closes under it needs no cut: the peer sees
that link end, and declares this node down (I07).

### A link ends as its reader's read says

The inbound handler never selects on its stream's context: it reads until
`RecvMsg` fails. A stream the peer half-closes, as `Stop` does, ends with
`io.EOF` after every frame; one the peer cancels may lose frames gRPC had
already buffered, since gRPC's server may return the cancel from `RecvMsg`
ahead of them. The peer is declared down once the reader has dispatched
what it read (I07).

On the outbound side, the stream's reader is what ends the link too. gRPC's
`Send` on a stream the server has ended returns `io.EOF`, which says only
that it ended; the writer that gets it puts back what it did not write and
leaves the link to the reader, whose `Recv` returns how the stream ended,
cleanly or with the server's status. A session that ends with the link
then ends with no error, or with that status (in `OnLinkDown`, and in the
`LinkError` of the calls it fails), not with `io.EOF`. Any other error of
`Send` is the client's own, and loses the link at once.

### A failed dial backs off

`Config.DialTimeout` (5 s by default) bounds a dial: resolving the address,
connecting, and the handshake. After one fails, everything routed to that
peer fails at once for a while with a `LinkError` that matches
`ErrNoConnection` and whose `Unsent` is set, rather than each send waiting
out a dial of its own: sends, calls, exits, replies, `Down`s; a `Monitor`
gets `Down{noconnection}` at once and cuts the peer's link to this node,
and a reply or a `Down` that cannot go cuts the link its request came by
(above). The wait starts at a 32nd of
`Config.DialBackoff` (5 s by default) and doubles to it, up to a fifth less
for jitter, so nodes that lost one peer do not all dial it again at the same
moment. Then one send dials again while the others keep failing, so a hung
peer holds one sender at a time: a half-open breaker. A backoff whose wait
ended more than `DialBackoff` ago is forgotten, and the next failure starts
the doubling afresh. A negative `DialBackoff` dials again at once.

| What happens | Effect on the backoff |
|---|---|
| a dial succeeds | the backoff is forgotten; a link that then ends young doubles from the wait its dial came after (next row) |
| a link ends within `DialTimeout` of coming up | counts as a failed dial: a path that lets a dial through and then breaks, a proxy cutting streams, a peer cutting links for answers it cannot route back |
| the peer opens a link to this node | the next send dials at once, keeping the doubling: the peer is up, which does not mean this node can reach it |
| `Membership` reports the peer up (not as an older incarnation), or `Disconnect` | ends the wait |

`NodeInfo.Links` shows such a peer as a down outbound link with `RetryAt`
and the last error. Retries are not part of it, since delivery stays at
most once.

### Queues are per peer, and may be bounded

A link's queue is unbounded by default, as Erlang's distribution buffer is.
`Config.MaxQueued` and `Config.MaxQueuedBytes` bound what it holds: the
envelopes queued or being written, and the bytes of their bodies
(`LinkInfo.Queued`, `QueuedBytes`). A message or a call to a peer whose link
is full fails at once with a `LinkError` whose `Err` is `ErrLinkBusy` and
whose `Unsent` is set, and the sender decides: drop it, send it later, or
shed the load behind it. Each peer has a link of its own, so a peer that
cannot keep up refuses what is sent to it and holds up no one else. Erlang
suspends a sender on a busy distribution port; proc fails the send, since a
sender that blocks on a peer can deadlock with it. Replies, `Down`s,
monitors and exits are queued regardless, and count (I16): the peer waits
for a reply or a `Down`, and a refused one would have to cut its link.
Past the link, gRPC's flow control bounds what the transport holds.

### Link events are per session

`Hooks.OnLinkUp` runs when the first link with a peer goes in, either way,
and `OnLinkDown` when the peer is declared down, in that order however the
two race (I11): a session's end waits for its start to be announced. A
link that breaks and comes back while the other way stays up is neither.
So while the node runs, link-ups less link-downs is the peers it has a
session with.

### A graceful Stop flushes first

`Stop` cancels every process, which `Receive` reports as an error, and
waits, until its ctx is done, for them to exit; a process that returns that
error exits with `shutdown`, and its watchers get their `Down`s on links
that are still up. Then every outbound link flushes and half-closes at
once, and each is waited on until its peer ends the stream or the ctx ends,
so a peer that never ends its stream holds its own link to the deadline,
not the others. It closes the
inbound links, waits for every session start still being announced, fails
with `ErrNodeStopped` the calls still waiting on a peer and those its
callers still wait on a process that outlived the wait (they may have been
handled), and waits for dials in flight, whose links it discards, for the
`Membership`'s watch to end, which it does once `Stop` has begun (its
member hooks may run as the links close), and for every change to links under way when it began (`settling`, `closing`): a
peer's link that ended, or a `Disconnect`, has run its hooks, and a writer
that a close cut short has reported its dead letters. Since it waits for
processes and hooks, none of them may call it. `Stop` announces no session's end,
and, unless ctx cut its waits short, no hook runs on the node's goroutines
once it returns (I11): a process that outlives a cut `Stop` still runs
`OnExit` when it ends. It returns ctx's error if ctx cut any of these waits
short. A `Stop` made while the first runs returns at once, an error that
matches `ErrNodeStopped`, since it cannot say the node has stopped; a later
one waits, until its own ctx is done, for what the first may have left
running, and returns nil on the same terms.

Closing a link can wait on user code: an inbound link closes under the lock
its dispatch holds, through any hook a frame runs, and an outbound one's
close reports what it still held as dead letters. So the first `Stop` does
this work on a goroutine of its own (`tearDown`), and every `Stop` waits
for the same channels, each until its own ctx is done: the processes
exited, then, once the links are closed, no change to links under way and
no dial, and the `Membership`'s watch ended, which nothing orders with the
links. `tearDown`'s own waits end early only once the first `Stop` has
given up, so one that returns nil has seen each part done. A `Stop` that
its ctx cuts short returns then, once `tearDown` has taken the links and
marked the node stopped, which runs no user code (`taken`): the node takes
no new link, though a hook may still hold one it closes. The links then
close, and the calls still waiting fail, after it: a call queued on a link
fails as unsent when the link closes, which `failCalls` would answer as
possibly handled had it come first. It leaves
nothing waiting behind it: a retry adds no goroutine, and a later `Stop`
that returns nil has seen every part done (I11).

### The protocol's version

The dialer sends its `protoVersion` in the handshake, and a server refuses
one of another, so each side of a link speaks the other's. A change to `proc.proto` or to the handshake's metadata keys bumps
it, and a test holds the two together: it hashes the node protocol's
descriptor and the keys, and fails until the version is bumped and the new
hash recorded, or, for a change that leaves the bytes peers send as they
were (a comment, a rename), the hash added under the same version (I27).
The release notes say whether nodes of the last release and the new one can
share a cluster.

`protoVersion` is 3, the wire of v0.5.0. Version 2, the wire
of v0.4.0 to v0.4.3, sent the server's `Hello` in a `Frame`, the incarnations
of an envelope's processes, XORed with those of the link's ends, and each body
type once a frame. Version 1, the wire of v0.1.0 to v0.3.2, named each
envelope's body type in full.

## Links, monitors and exits

**A monitor fires at most once, and exactly once for a target that ended,
does not exist, or cannot be reached** (I21): with the target's exit reason,
`noproc`, or `noconnection`; one that gets no link cuts the peer's link to
this node, so the peer's watches fire too (I38, [What cannot go cuts the
peer's link](#what-cannot-go-cuts-the-peers-link)). `Demonitor` takes it
back, with a `Down` already in the mailbox, which `Receive` passes over
(I37): a process can monitor before it calls, and give up, with no `Down`
left to receive. Until `Receive` passes over it, it counts in the mailbox's
depth and against its limit.

**A link is one way**, as in ergo: after `p.Link(b)`, `b`'s exit ends `p`
with `b`'s reason, whatever it is, `normal` included; `p`'s exit leaves `b`
alone, and `b` links to `p` for the other way. A link says "this process
cannot go on without that one", so a normal end of the target ends the
linker too. A link fires as a monitor does (I31): a target that does not
exist ends the linker with `noproc`, one whose node cannot be reached with
`noconnection`. A second link to the same target is the same link, and
linking to itself does nothing.

- **On the wire a link is a monitor.** Only the linker's node tells the two
  apart: when the `Down` arrives, a monitor's is queued as a message, and a
  link's ends the process, its context cancelled with an `*ExitError`. So
  everything monitors get, links get: `noproc`, `noconnection`, stale
  incarnations. One that traps exits gets the target's last messages first
  too. One that does not hears of its own end before them, as of any exit
  ([An exit comes before queued mail](#an-exit-comes-before-queued-mail)).
- **Trapping exits.** `SetTrapExit(true)` turns links' exits into messages,
  `Msg{Exited: &Exited{PID, Name, Reason}}`, in order with the rest. A
  request to exit, `Exit` from a process or `Node.Exit`, is never trapped: a
  goroutine cannot be killed, so `Exit` is the one request a process cannot
  refuse by configuration. That is where proc parts from Erlang and ergo,
  whose explicit exit signals trap like a link's.
- **Spawning linked.** `LinkParent()` links the child to its parent and
  `LinkChild()` the parent to the child, both inside the critical section
  that admits the child, as `SpawnMonitor` does its monitor, so neither
  side's exit is missed however soon it comes. Both together are Erlang's
  `spawn_link`. `Node.Spawn`, which has no parent, refuses them. A process
  of another node links to a child once a call names it (see
  [Watching a process a call returns](#watching-a-process-a-call-returns)).

Two-way links, Erlang's, need the rule that a process that does not trap
exits ignores a `normal` exit, or a helper that finishes would take its
parent with it, and they need both nodes to agree: Erlang's link protocol
gained unlink ids and acknowledgements in OTP 23 to settle races between
link, unlink and crossing exits. A one-way link is a monitor, which each
side already handles alone.

**`Node.Wait` is a watch without a process** (I26). It waits until a process
of this node exits, or its ctx is done, and returns the exit reason: what a
program that runs its services under one supervisor needs to stop when it
gives up, and what an extension needs to act when a process ends (release
its global names, forget what it registered). It places a watcher whose PID
is the node's own on the process, and the process's `Down` answers the
waiter rather than a mailbox. It is local only: a `Down` to the node's PID
over a link would have no process to carry it, so a target on a peer is an
error, and one that no process holds, or that has exited, is `ErrNoProc`.
An exiting process answers its waiters after its other watchers (I43), so
once `Wait` returns the reason, a call to one of them comes after the
`Down`. A `Wait` that finds the process already gone returns `ErrNoProc`
at once, whose watchers may still be hearing of it: actor's `Children`
does not rely on this order, and waits for a gone child's `Down` itself.

### An exit comes before queued mail

A process asked to exit hears of it at its next `Receive`, ahead of all it
has queued (I48), as an exit signal ends an Erlang process that does not
trap it, and as ergo's urgent queue and ractor's stop port go ahead of
messages. Its context has ended by then, so a handler that uses it would
fail on each message of the backlog: a process that drained first would do
that for as long as the backlog lasts, and outlive its supervisor's
patience. `Receive` reports the exit first only once. A process that owes
its queued messages something, a topic its events say, goes on receiving
after the error until it gets another. One that returns leaves its mail as
dead letters, and its calls fail with `ErrNoProc`. So a message sent just
before an `Exit` may never be handled, even by an idle process: to have
earlier messages handled first, send one that asks the process to finish,
and let it return. Nor does a process hear what one it is linked to sent it
last, a worker its result say, unless it traps exits: a link says that the
process cannot go on, and a monitor, whose `Down` comes after that message,
is for one that can.

An `Exited`, which a process that traps exits gets in place of its own
end, is a message like a `Down`, and waits its turn behind what is queued.

## Delivery and errors

**Each message and call is delivered at most once** (I15). A link's queue
hands each envelope to one write; what the writer did not write goes back
in front of the queue, and nothing is ever sent twice. Retries are not the
core's: every send would pay for a store and acknowledgements most do not
need.

**What is safe to send again.** Only a `LinkError` whose `Unsent` is set
says that the message never left this node: the peer could not be reached,
dials to it are backed off, its link was full (`ErrLinkBusy`), or a call was
still queued, unwritten, when its link closed. Otherwise it may have been
handled: a call whose link broke while it waited for the reply, a call
whose ctx ended (`ctx.Err()`), a call still waiting when its node stops
(`ErrNodeStopped`). `Unsent` is the field, not `Sent`, so a `LinkError`
built without it claims nothing. A `Call` with a ctx already done sends
nothing.

**What is not an error.** `Send` returns once the message is queued, and
its error means only that the message could not leave its node: it could
not be encoded or was too large, the peer could not be reached or its link
was full, or ctx ended while it waited for a dial. A message
to a process that does not exist, that does not take its type, or whose
mailbox is full is a dead letter of the target's node, or, for a process of
an earlier incarnation of a peer, of the sender's, counted in
`NodeInfo.DeadLetters` and passed to `Hooks.OnDeadLetter`, as are messages queued on a link that broke
before or while writing them. A sender that must know calls.

| Error | Means |
|---|---|
| `ErrNoProc` | no such process, or it exited before answering; or a `Policy` refused the call |
| `*LinkError` (`errors.Is` `ErrNoConnection`) | the peer could not be reached, or its link ended; `Peer`, `Err`, and `Unsent` as above |
| `ErrLinkBusy` (in a `LinkError`, `Unsent`) | the link to the peer holds as much as `MaxQueued` or `MaxQueuedBytes` allow |
| `ErrMailboxFull` | the callee's mailbox is full (`WithMailboxLimit`); the call was never handled |
| `ErrTooLarge` | the message, call or reply encodes larger than `MaxMessageSize` |
| `ErrType` | the callee does not take the request's type, or the reply is not of the caller's `R` |
| `*RemoteError` | the handler's error; only its text crosses the wire, and `errors.Is` matches by text, so a handler that answers with a sentinel gives the caller an error that is that sentinel |
| `ErrNodeStopped` | the node is stopping or stopped; a call waiting then may have been handled |
| `ErrNameTaken`, `ErrNotCall` | a name held by another process; a `Reply` to a message that is not a call |
| `*ExitError` | the cause of a process's context when it was asked to exit, or a linked process exited: `Reason` |

**Silence is the application's to notice.** gRPC keepalive on both sides
(client `keepalive.ClientParameters`, server `keepalive.ServerParameters`)
turns a silent partition into a stream error; proc does not set it, the
application's gRPC configuration does, in `Config.DialOptions` and on its
server. `Membership` is the verdict for what keepalive cannot see.

**So is flow control.** A link's frames flow from the dialer to the peer's
server, under the window that server grants. By default gRPC grows that
window from an estimate of the connection's bandwidth, and the estimate
pings the dialer whenever data arrives with no such ping outstanding, until
the window reaches 16 MiB. On a busy link that is a ping and its answer for
nearly every round trip: over in-memory connections, a remote call made
one at a time took a quarter longer with it, on one core or fourteen;
over loopback TCP, on 14 cores of an M3 Max, 42 µs rather than 35 under
macOS and 29 rather than 10.5 under Linux in a container on it, where a
message sent while 16 were on their way took 2.3 µs rather than 1.3. A
server given `grpc.InitialWindowSize` and `grpc.InitialConnWindowSize`
keeps both windows fixed and sends none. Either alone fixes both, the
other at gRPC's least, 64 KiB, so a server sets the two together, each to
cover a link's bandwidth times its round trip, or a distant peer sends
slower than it could: with both at 64 KiB, a flood over loopback took 29%
longer under Linux than with gRPC's own.
`proctest` and `procserver` fix both at 1 MiB, as large as a link's frame
of many envelopes, and `Register` asks a program with a server of its own
to. A link then carries at most 1 MiB a round trip, 10 MiB/s to a peer
100 ms away, where gRPC's own windows would grow to 16 MiB: a program
whose peers are that far gives `procserver` larger windows.

## Admission

```go
type Op uint8 // OpSend, OpCall, OpMonitor (a link travels as one), OpExit
type Policy func(op Op, name string) bool

Admit func(ctx context.Context, peer NodeID) (Policy, error) // in Config; needed with a Resolver or Membership; the peer's credentials are in ctx (grpc/peer)
func AdmitAll(context.Context, NodeID) (Policy, error)
```

An admitted peer may otherwise ask anything of any process, `Exit`
included, which a process cannot trap: right for the nodes of one
installation, wrong for a partner's or a tenant's. So `Admit` both refuses
a link and, when it admits one, returns what the peer may ask over it
(I17).

| Rule | Why |
|---|---|
| **Required of a node with peers; unset admits nobody.** `NewNode` refuses a config with a `Resolver` or a `Membership` and no `Admit`: the peers' replies to its calls come over their links to it, which it would refuse, so its calls would wait out their deadlines (I19); and one with an `Admit` or a `Membership` and no `Resolver`, whose replies to its peers would have no route. A node alone needs neither, and one alone on a server refuses every link, which the peer sees as `PermissionDenied` naming the unset field. `AdmitAll` admits every peer, for a network where whoever reaches the server is trusted; elsewhere the application's `Admit` checks what the peer's credentials prove | The node's service is mounted on the application's server, which may face more than the cluster. A peer is who its metadata says, so one admitted without proof may claim any node's name with a newer incarnation, and this node then refuses the real one for as long as it runs; it may also exit any process. Erlang asks for a cookie for the same reason; Proto.Actor checks nothing |
| **The scheme is the application's.** proc ships `Admit`, `Policy` and `AdmitAll`, and no check of a certificate. `Config`'s mutual-TLS example is the reference, its certificate authority included: the server verifies client certificates; `Admit` takes a peer whose verified certificate names its node exactly, a DNS subject alternative name equal to the name or an IP one equal to the address the name is, with no wildcard; and a dial takes a server whose certificate names the node dialed, by its `ServerName` and the same exact match. Tests check those functions | How a credential names a node is decided where the credentials are, by the application: its CA, and whether a node is a DNS name, an IP address, a SPIFFE ID or a URI. One scheme in the core would be wrong for every installation that names its nodes another way, and an example is code the application reads and owns |
| **Of who dials.** A dialer checks that the server's `Hello` names the node it dialed, and takes its word for it; that the server is that node is for the dial's credentials: `DialOptions(peer)` can give each peer's TLS a `ServerName` of the node's name, which crypto/tls matches by a wildcard too, and a `VerifyConnection` that matches it exactly, as the mutual-TLS example does | Server certificates commonly name hosts, not nodes, so proc does not check it itself |
| **One decision per link.** The `Policy` is kept on the inbound link and judges every request the peer sends on it; a nil one lets everything through. It runs on the goroutine that reads the link, so it should not block | Whether a peer may link and what it may do come from the same evidence, so they are one decision; two hooks would read the certificate twice and could disagree |
| **By the name of the process.** A request by name is judged by that name, one by PID by the name the process was spawned with, "" if none | A name is what a node offers others; a PID is not a capability, since incarnations and IDs can be guessed |
| **Refused is not there.** A refused call fails with `ErrNoProc`, a monitor or a link gets `Down{noproc}`, a message or an exit is dropped; this node counts a dead letter with reason `denied` | The peer learns nothing of what it may not reach, and nothing on the wire is added for it |
| **Answers always pass, from whom they answer.** Replies and `Down`s answer what this node asked, a demonitor takes back what the peer placed; none is judged. A reply answers only a call that went to the peer it came from, and a `Down` ends only a watch of one of its processes | A process here can call and monitor any process of the peer, whatever the peer may reach here; and one admitted peer must not answer for another, its refs known or guessed |
| **Only the links.** Another service on the same server, an Inspector say, is guarded by the server's interceptors | It is another service on the port, not a peer's link |

The usual `Policy` is a few lines: for a node of another installation, the
names it may reach, and no exits.

```go
// export lets a peer send to, call and monitor the processes registered
// under names, by name or by PID, and nothing else: no unnamed process, no exits.
func export(names ...string) proc.Policy {
	return func(op proc.Op, name string) bool {
		return op != proc.OpExit && name != "" && slices.Contains(names, name)
	}
}
```

## Discovery interfaces

```go
type Resolver interface { Resolve(ctx context.Context, node string) (addr string, err error) }
type ResolverFunc func(ctx context.Context, node string) (string, error)
type StaticResolver map[string]string // a fixed node -> address map

type Membership interface { Watch(ctx context.Context) (<-chan MemberEvent, error) }
type MemberEvent struct { Member Member; Up bool }
type Member struct { Name string; Incarnation uint64; Metadata map[string]string }
// StaticMembership: a fixed member list, beside StaticResolver.

Names interface{ Lookup(name string) (PID, bool) } // Config.Names, see Global names
```

**`Resolver` is required**: it is how a node finds a peer's gRPC server.
`Resolve` must return once its ctx is done, which is what bounds a dial by
`DialTimeout`. `Node.Dial` reaches a peer's server the way the node does,
resolver and dial options included, for another service registered there.

**`Membership` is the cluster-wide verdict**, on top of the fast but local
link-loss signal: the split Erlang has between the `net_kernel` tick and an
external registry. It catches a crashed peer behind a half-open connection
even when keepalive is not configured. `Start` watches it, and `Stop` waits
for the watch to end, which it does once its ctx is done. A watch `Start`
gives up, because its ctx ended during `Watch` or `Stop` began meanwhile,
is read until the `Membership` closes it, its events dropped and no hook
run; a `Start` that gives up because `Stop` began returns `ErrNodeStopped`
(I11, I25).

```mermaid
sequenceDiagram
    participant E as Membership (an etcd lease, say)
    participant A as node a
    Note over E: b's lease expires: b stopped keeping it alive
    E-->>A: b, incarnation 7, down
    Note over A: a's links with b, incarnation 7, are dropped: monitors fire Down(noconnection), calls fail "left the cluster"
    Note over A: incarnation 7 stays the newest of b that a has seen — older incarnations stay refused
    E-->>A: b, incarnation 8, up
    Note over A: the backoff from b ends, links with an older incarnation would go ("restarted as incarnation 8"), and b's count starts from 0
```

A `down` for the newest incarnation of the peer this node has seen, or for
incarnation 0 (whichever it is), drops the peer's links; an `up` for a newer
one drops the older one's, its count of ended sessions starting from 0; an
`up` for an older one is ignored, as a link from it would be refused, and
`Members` does not list it; an `up` for the newest, or for incarnation 0, an
incarnation not known, drops nothing. Every `up` but an older one's ends the
backoff. None of these lifts the fence (I09).

**`Members`** lists what the `Membership` reports up, ordered by name, each
as the last record reported for it that is neither older than the one
listed nor older than the newest incarnation seen (an `up` with incarnation
0 replaces any), this node among them once it is reported: the input for
placement by a member's metadata. A member whose name is empty or cannot be
a node's (see the handshake), or whose metadata is not valid UTF-8 or is
over 16 KiB, is left out with a warning, never listed with its text
changed (I20). `Hooks.OnMemberUp` and `OnMemberDown` run on the goroutine
reading the `Membership`, once `Members` shows the change, once per change;
an event that changes nothing, a member reported up again with the same
incarnation and metadata, runs neither (I32).

**`StaticMembership`** is the member list of a fixed cluster, as
`StaticResolver` is its address book, and one map may be both, unchanged
while a node uses it: its `Watch` reads only the map's keys, and reports
each of its nodes up, in name order, as incarnation 0, an incarnation not
known, and none down. A program
without a discovery service then has `Members`, which lists every node of
the map, reachable or not; links still notice a dead peer by themselves.

**Publishing a node is the application's.** proc reads nothing it would
publish, so the address and metadata a node registers under go through the
discovery extension, after `Start` returns, and are withdrawn after `Stop`
returns: then, unless `Stop`'s ctx cut it short, the node's processes have
exited and their `Down`s have reached its peers, which see `shutdown`, not
the `noconnection` a withdrawal first would give them. `Member.Metadata`
is what the `Membership` reports; proc only checks that it can travel and
compares it to tell a change, and never interprets it. A `Member` has no
address: links are dialed through the `Resolver`, and a `Membership` says
which nodes are alive, not where they listen.

## Observability

What processes exist, what is in their mailboxes, what each says about
itself, and what crosses the wire are answered by the package itself, and
the tools that show them (an Inspector service, a CLI, an MCP server) are
clients of that API. Three rules:

1. **Counters are always on and cheap.** Atomics on the process and the
   link, read by snapshot. No sampling, no configuration.
2. **Nothing in the core imports a metrics or tracing library.** `Hooks` is
   the one tap; OpenTelemetry is an extension that implements it.
3. **The Go API is the source of truth.** A tool sees what the snapshots,
   `Inspect` and `Hooks` give it, and nothing else.

### Snapshots

```go
type Info struct { // one process: Node.Process, Node.Processes, Hooks.OnSpawn and OnExit
	PID           PID
	Name          string // WithName
	Label         string // WithLabel; the low-cardinality key for metrics, the type of M by default
	Type          string // the Go type of M, for display
	Parent        PID    // the spawning process; zero for Node.Spawn
	State         State  // StateIdle, StateRunning, StateWaitingReply, StateExiting
	StartedAt     time.Time
	Mailbox       MailboxInfo // Depth, Peak, OldestAge, Limit
	Received      uint64
	Sent          uint64
	CallsInFlight uint32
	Calls         []CallInfo // those calls, oldest first, the 16 oldest at most: To, Name, Type, Since
	Unanswered    int        // calls to it, queued or taken, that it has not answered
	LastMessage   string     // the proto full name of the last body taken
	Monitors      int    // held by this process
	Links         int    // held by this process
	Watchers      int    // processes monitoring or linked to this one
	TrapExit      bool
	Busy          time.Duration // not waiting in Receive since it started, waits in Call included
	BusyFor       time.Duration // since its last wait ended or it took a batch; 0 while it waits
}

func (n *Node) Processes() []Info // ordered by PID
func (n *Node) All() iter.Seq[Info] // the same processes, each read as the range reaches it
func (n *Node) Process(pid PID) (Info, bool)
func (n *Node) Mailboxes() MailboxesInfo // how many processes hold mail, how much, and the three worst
func (n *Node) Info() NodeInfo    // ID, StartedAt, counts, dead letters, Links []LinkInfo
```

**`Busy` is what saturation is read from.** Its growth between two
snapshots over the time between them is the share of that time the process
was busy, so a tool that polls has the rate without the node keeping a
history. Only a wait in `Receive` is not busy. The clock is read as a wait
starts and ends, and once per batch of queued messages rather than per
message. `BusyFor` counts from the later of the last wait's end and the last
batch: at least as long as the current message has taken.

**`All` is for a node of many processes.** `Processes` holds a snapshot of
each at once, 305 bytes a process; `All` holds their IDs, 8 bytes, for as
long as the range takes, and what it yields is the caller's to keep or not:
an Inspector sends a list as its client reads it, or keeps the ten deepest
mailboxes. The snapshots are then of different moments, as `Processes`' are,
only further apart, and a process that has exited before its turn is left
out. Of 10,000 processes, on an M3 Max, a range took 0.75 ms and 164 KB,
`Processes` 1.5 ms and 3 MB.

**`Mailboxes` is for asking a node often whether it keeps up.** It looks at
every mailbox once and snapshots only the three processes it names. The
deepest is the furthest behind; but one of 95 items of the 100 that
`WithMailboxLimit` lets it have is nearer to refusing one than another of 500
without a limit, and a stuck process may hold a single item, which is old:
hence `Fullest` and `Oldest`. A mailbox of one item is full each time it has
mail, and of a thousand quick workers with one some is at any time: so that
they do not hide the one that is stuck, a mailbox counts as fullest once its
mail has waited 100ms, or is 10 items, as that of a quick process that is sent
more than it can take is full of mail that is young. Each process named has
the depth and the age that it was picked for, or one that kept up meanwhile
would show an empty mailbox, as if no process were behind. It takes no lock
but each mailbox's, as a snapshot does, and reads the process table as it was
when it began: one that has exited since has an empty mailbox, and is not
counted. The totals are not kept as messages come and go, which would have
every send and receive of the node write to one place. On an M3 Max it took 8
µs of 1,000 processes, 4 ms of 100,000, and 8 ms if each of those held mail,
and allocated nothing; a process calling another took no longer while it ran
again and again, the cores not all busy.

**A stuck process says whom it waits on.** Each process lists the calls made
as it (`madeCalls`), under its lock, from `callBegins` to `callEnds`, and a
snapshot shows the 16 oldest: whom each is to, its request's type and since
when. From one process to the next that is the chain of who waits on whom,
which ends at the process that is stuck, or comes back round to the first.
`Unanswered` is the other side of it. The list is linked, its entries reused
(`Node.made`), so that a call allocates nothing for it and ends as fast among
ten thousand as alone. It has the type's name and not the request, which is
the callee's to change while the call is in flight: protobuf panics on a
message read while another goroutine resets it. In two runs of 10 rounds
against the build before, on an M3 Max and under Linux on it, a process's
local call took 9 to 43 ns longer than its 760 to 780, and 64 at once from
one process, which share its lock, 5 to 8% longer. Over TCP one call at a
time took no longer, and 64 at once 6% longer in one run on the M3 alone. A
snapshot of 10,000 processes that each wait on a call took 2.3 to 2.5 ms
rather than 1.5 to 1.7, about 80 ns and an allocation for each; one of as
many that wait on none, up to 10% longer under Linux.

**Taking a queued message makes one atomic write**, to the mailbox's count
of what its process kept, which `Received` reads, as `tryPop` takes it.
`State` is read from the busy clock, idle while `Receive` waits, so no
state is written for a message; what sends inherit is cleared only if the
last message set it. A `Down`, the one item `Receive`
may pass over, comes off the count of what was pushed as it is taken, and
goes back on, with the count of what was kept, if it is kept, both under
the mailbox's lock, where the depth and a limit are read; what is left at
exit comes off it too. On amd64 each atomic write is a full fence, and what
sends inherit shares a cache line with what senders read of the process:
with four more atomic writes on every message, a local stream took 1.7
times as long. Counting every item as the process keeps it rather than
as `tryPop` takes it, so that a `Down` is counted as any other, makes the
same write later: with `procs` a `sync.Map`, a local flood took 31% longer
under Linux, and twice as long under macOS.

**A process can give back the buffers of an exceptional burst.**
`TrimMailbox` runs on the receiving goroutine. With the producers locked
out it drops both buffers if empty, neither otherwise (I49). It leaves
the counters, exit mark and wake-ups alone. Another delivery may follow
immediately. A process expecting another burst can keep the buffers for
reuse instead. The [burst test](PERFORMANCE.md#two-costs-that-outlast-the-send)
measures the cost of keeping them.

**A stream's speed depends on which side is ahead.** A sender ahead of its
receiver fills the producers' buffer while the receiver works through the
last batch, and each side runs on its own. A receiver that keeps pace swaps
batches of one to five messages, and the mailbox's lock and the slots it
swaps pass between the two cores on nearly every message. On an M3 Max a
local stream took about 40 ns a message one way and 95 to 140 the other,
and a few nanoseconds on either side decide which: the write made as the
receiver kept a message rather than as it took it, or a lookup 4 ns slower,
each turned a stream into lock-step. A receiver faster still keeps pace
without it: with the one-channel wait below, and an inspect check that is
one atomic load rather than a channel's, a local stream took 35 to 38 ns in
15 runs of 16, its producers' buffer never growing, and 44 to 64 in the
rest, more often with other work on the machine. Builds since, with the
same mailbox, have taken 53 ns in every run, and 36 with one of its fields
moved to a cache line of its own: which mode a build falls into depends on
more than the code a change touches, so a change to either side is
measured with streams that keep pace as well as with floods.

**The receiver's bookkeeping stays, and `Waited` rides on it.**
`OnReceive`'s `Waited` reads no clock of its own: it is the clock read
when the process takes a batch's first item, which `BusyFor` makes, less
the batch's stamp, which `OldestAge` makes (`batchTaken`, `batchWait`), so
each message of a batch has the batch's wait. Without the clock read per
batch that `BusyFor` needs, the receiver kept pace, and on the M3 Max a
local stream on 14 CPUs took 149 ns rather than 53, and one with 16
messages in flight 201 rather than 166. Without the sender's clock read
per batch, for `OldestAge`, a call or a one-at-a-time stream took at most
7% less on the M3 and 6% under Linux, where nothing contends for the lock:
moving the read out of the lock would gain nothing there, and stamping
lazily would leave a stuck process's queue unstamped. Looking
`LastMessage`'s name up only when the body's Go type changes saved 3 ns of
the receiver's work and moved the benchmarks by 1 to 4%, some up and some
down: not worth the special case it needs for dynamicpb's messages, whose
one Go type serves every proto type. An item keeps the 104 bytes it took
with a stamp of its own, padded: at 96, under Linux, `Receive` took 4 to
10% longer than v0.4.3's in two runs, and a local stream 16 ahead 4 to 5%
longer. Padded, neither did in the second run, which measured both against
v0.4.3 in the same rounds.

**A waiting process waits on one channel**, its mailbox's signal. A
`select` over three, the signal, inspect requests and the process's ctx,
cost 100 to 130 ns a message to a goroutine that waits for each, on an M3
Max, in a harness of bare channels. Whatever ends the process's ctx
signals it (`end`): an exit, an exit signal, and `Stop`, which ends each
process's ctx itself rather than count on the node's reaching it. Before
cancelling, each notes that an exit is due (`exitComing`), which `Receive`
reads, an atomic, before it takes any mail (I48). An `Inspect` queues
its request on the process (`asks`, counted in `asked`,
which `Receive` reads without the lock) and signals. `Receive` looks for
requests after each wake, and at the ctx before each wait: a signal wakes
one wait, and a `Receive` called after its ctx ended must not wait for
another. Only `ReceiveTimeout` selects, on its own ctx beside the signal.
A local caller waits on its answer alone if its ctx never ends, and its
answer's channel is reused once answered, as only its one holder sends on
it (`answer`): a local call allocates nothing of its own. Together, on the M3 Max: a local call to an echo took 726 ns
rather than 872, 599 rather than 829 with a ctx that never ends, and a
stream whose sender waits for each message to be received 334 to 418 ns
rather than 446 to 574, on 1 and 14 CPUs.

**A delivery finds its process in a table of slots, with no lock.** `procs`
is a power of two long, each process in the first slot free, when it was
spawned, from its ID's: its ID times 2^64 over the golden ratio, which lays
IDs handed out in order evenly over the table. On the raw ID, those of
long-lived processes would hold a run of slots that a later ID, come round
to the same slot, probes through: a thousand of them, a thousand slots. It
is written under `n.mu` and read with no lock, a miss read again under it
(I46). An exit marks its slot `gone`, which a later spawn may take, as IDs
are never reused. The table is rebuilt over four slots a process when
processes and marks fill three quarters of it, or when exits leave it four
times longer than it would be built, so its size follows the processes that
run. On an M3 Max a lookup takes 3.4 ns, a `sync.Map`'s 10.7, and a map
read under `n.mu` 5.7, its read lock a write to one word that every sender
on the node makes. With `procs` a `sync.Map`, as `names` is, under Linux a
local stream 16 ahead took 7.6% longer, a traced one 256 ahead 11.5%, and
a spawn two allocations more, in 6 rounds; only a traced call between
nodes took less, 2.9%.

**`LinkInfo` per peer and direction:** state (`LinkUp`, or `LinkDown` for a
peer whose dials are backed off), established at, reconnects, sessions
ended, envelopes and body bytes carried, envelopes and bytes waiting to be
written, the last error, and when a peer whose dials fail is dialed again.

### Self-inspection

Ergo's `HandleInspect` is the most useful debugging feature it has: a
process publishes what it currently believes.

```go
addr, err := node.Spawn(fn, proc.WithInspect(func() map[string]string {
	return map[string]string{"state": rec.state.String(), "pending": strconv.Itoa(rec.pending)}
}))
state, err := node.Inspect(ctx, addr.PID())
```

The function runs **on the process's own goroutine**, inside `Receive`, so
it reads state without a lock: an inspect request is served by `Receive`
between two messages, ahead of what is queued. A process busy in a handler
answers when it next calls `Receive`, and `Inspect`'s ctx bounds the wait;
if the ctx ends before the process takes the request, `Inspect` takes it
back, and the error says how long the process has been busy, which is
itself the diagnosis; an answer that came as the ctx ended is returned
rather than dropped. A request is taken back too if the process ends
first (`ErrNoProc`); once taken, its answer comes. `Receive` serves the
requests waiting as it starts, so one asked while another is served is
served at the next wake, which its own signal makes, after the next
message if one is queued: a stream of them never keeps a process from its
mailbox. This is how ergo's urgent queue behaves, without a second queue
in the API. It stays in the core because nothing outside can run code on a
process's goroutine between its messages.

### Hooks: the one tap

```go
type Hooks struct {
	OnSpawn      func(Info)
	OnExit       func(info Info, reason string)
	OnSend       func(s SendInfo, md Metadata) (Metadata, Done)    // before a send or call leaves its sender
	OnReceive    func(r ReceiveInfo, md Metadata) (Metadata, Done) // when a process takes a message, a Down or an Exited
	OnDeadLetter func(from, to PID, body proto.Message, reason string)
	OnLinkUp     func(peer NodeID)
	OnLinkDown   func(peer NodeID, err error)
	OnMemberUp   func(m Member) // Members lists it anew, or changed
	OnMemberDown func(m Member) // Members lists it no more
}
type Done func(err error)

// Config
Hooks []Hooks
```

A tap sets the fields it needs and leaves the rest nil, and
`Config.Hooks` lists any number of taps. A field added to `Hooks` breaks
no tap, which names its fields, so a new hook is a minor release. The
node sorts the funcs by kind once, in `NewNode`, leaving out the nil
ones, so an event no tap hears costs a length check. This is the shape of
`httptrace.ClientTrace`.

Every hook runs synchronously on the goroutine doing the work, never
holding the node's lock or a process's (I23). It must be cheap, since that
work waits for it. It may inspect the node (`Info`, `Processes`, `Process`)
but not otherwise call back into it. `OnDeadLetter` for a peer's message
runs on the goroutine reading its link, holding that link's lock, which
closing the link takes, so a `Disconnect` there waits for itself and leaves
the peer's teardown unsettled. `OnLinkDown` runs before its teardown
settles, which a dial to the peer waits for, so a send, call or watch to it
from there that dials waits for itself too. `Stop` waits for every hook. `OnSend` and `OnReceive` return the
metadata to use from then on and a `Done` that closes what they started: a
send once handed to delivery, a call once it returns, the handling of a
message at the process's next `Receive` or its exit. A process remembers the
metadata of the message it is handling, after `OnReceive`, and its own sends
inherit it: that is how a trace propagates, `OnReceive` opening the handling
span and everything the handler sends its child, without the application
threading a context through every handler. Taps run in the order
`Config.Hooks` lists them: each `OnSend` and `OnReceive` is given the
metadata the one before returned, and their `Done`s run in reverse, so the
first tap's span encloses the others'.

`OnExit` runs before the process's watchers hear of the exit, so an observer
sees it before anything it causes, a supervisor's restart say. `OnSpawn`
runs before the process does; one that panics does not keep it from running
(I29): the panic goes on to `Spawn`'s caller.

**One tap, not two.** A second tap, `Subscribe`'s lossy channel of
events, would publish each event where the matching hook is called with the
same data, so a `Hooks` that publishes rebuilds it exactly; `OnSend` and
`OnReceive` rewrite metadata, which an event cannot. A program that waits
for a process's exit uses `Node.Wait`.

**What a tap needs besides the hooks.** A `Hooks` that publishes is the
whole of such a tap but for two things the hooks cannot tell it. Where its
events stand against the snapshots: each hook that reports a change runs
once the snapshots show it (I39), so a subscriber that reads how far the
events went before a snapshot, then follows on from there, misses
nothing. And when the node has stopped: `Node.Stopped` closes once the
first `Stop` returns (I40), after which, if it returned nil, no hook runs;
no hook reports it, as `Stop` runs no `OnLinkDown` for the links it
closes.

### Logging

`Process.Log` is the node's logger (`Config.Logger`, `slog.Default()` if
unset, with a `node` attribute) with two attributes of the process: `pid`,
the PID's text, and `label`. They are part of the API, so a handler can key
on them: per-process log levels set at runtime are such a handler, outside
the core.

### Profiles

Goroutine dumps and CPU profiles are `net/http/pprof`'s; proc makes them
readable per process. A process's goroutine, and every goroutine its code
starts, carries the pprof labels `proc.label`, `proc.pid` and, when named,
`proc.name` (`ProfileLabel`, `ProfilePID`, `ProfileName`), set once at spawn
(I24). They are on the process's `Context` too, so `pprof.Do` over it adds
the application's labels rather than dropping these. Every other goroutine
the package starts begins with none, whoever started it: a process's send
starts a dial and the link under it, which would otherwise be charged for
their whole life to whichever process sent first. A PID in a profile is not
a metric's series, so the label-not-PID rule of metrics does not apply.

## proctest

```go
c := proctest.New(t, "a", "b", "c") // three nodes over bufconn, stopped when the test ends
c.Partition("a", "b")               // links between a and b break both ways, monitors fire; dials refused
c.Heal("a", "b")
c.Kill("b")                         // as a crash: no Down{shutdown}; peers have seen their links break when it returns
c.Restart("b")                      // a new incarnation
c.Stop("c")                         // gracefully
```

`NewWith` takes options: `WithHooks`, `WithLogger`, `WithConfig` (adjusts
each node's `Config`, each time it starts) and `WithServices` (registers
more gRPC services on each node's server), and `Cluster.Conn` and `Cluster.DialOptions`
reach a node's server from outside the cluster. Its nodes are admitted with
`AdmitAll`, get incarnations from a counter, so a restart is always newer,
and dial again at once after a failed dial (`DialBackoff` negative), so the
send right after `Heal` or `Restart` reaches the peer. `Restart` starts a
node once `Conn`'s connection to it has seen the old server stop (it waits
10s at most, longer than a node's `Stop` under way may take), so a call
made after it dials the new node; one made while the node was down leaves
the connection in gRPC's backoff, which `grpc.WaitForReady` waits out.

**Deterministic time is `testing/synctest`, not a clock interface.** Nodes
and clusters run inside a bubble as they are: a process waits on channels
the bubble sees, so `synctest.Wait` returns once every process waits;
timers, deadlines and `ReceiveTimeout` keep the bubble's fake clock, and
bufconn connections are channels too. One default changed for it: a
bubble's clock stands still until every goroutine waits, so the default
incarnation is one more than the last this program picked when the clock
has not moved, and a node made again under the same name still gets a newer
one.

`proctest` is held to the package's standard: every statement runs under
its own tests and the package's. Every test trusts it.

## procserver

```go
node, stop, err := procserver.Start(ctx, proc.Config{Name: "worker", Resolver: addrs, Admit: proc.AdmitAll, DialOptions: procserver.Plaintext}, lis)
defer stop(context.Background()) // the node, then the server, then waits for Serve
```

A node is mounted on a gRPC server the program owns (I25), and nearly every
program mounts it on one of its own: make the server, register the node,
serve the listener, start the node, and stop the node before the server, or
the server cuts the links the node is closing in order. `procserver` is
that, once, in a package of its own: the core still opens no listener, and
`Start` takes the one the program opened. Its server takes messages as
large as `Config.MaxMessageSize`, under flow-control windows fixed at 1 MiB
(see "So is flow control"). `WithServerOptions` and
`WithServices` put the program's credentials, keepalive and own services on
the server, as `proctest`'s `WithServices` does. A program with a server of
its own calls `Register` as before. `Plaintext` is the `DialOptions` of a
network without TLS, which gRPC refuses to dial unless told.

`procserver` is held to the package's standard: every statement runs under
its tests.

## How correctness is checked

The package's promises are subtle where they matter most (sessions, the
order of a `Down` behind the last message, a call answered once), and the
bugs found in them were found by running many interleavings, not by reading.
Five checks, each reaching what the others cannot:

**The invariant map.** [`INVARIANTS.md`](INVARIANTS.md) has a section per
promise: an ID, the promise in a sentence, the code that keeps it, the
tests that failed when it was broken on purpose, and how it was broken.
Every invariant was broken by hand, each edit run with `-race` and undone;
where nothing failed, a test that fails was written. A test that guards one
says so above its func (`// Guards I07.`), as a property of the formal model
does above it, and `scripts/invariants.sh` fails CI when no test guards an
invariant, a guard names none, two sections share an ID, or a section's
Guards or Model item differs from the tests or properties marked for it. A
new promise comes with its section and a test.

**The fuzzers check promises, not outputs.** `FuzzScenario` reads bytes as
operations on a three-node `proctest` cluster in a synctest bubble: spawns,
sends, calls, monitors, links, exits, partitions, kills and restarts, with
time passing between. It checks what the package promises of any run:
per-sender order, at most once, never to a restarted node's process, a call
gets its own answer or an error, a monitor fires at most once and exactly
once for a target that ended, a link likewise, nothing is left running.
`FuzzDispatch` and `FuzzServeLink` feed a node arbitrary envelopes and
streams (I18). CI replays the seed corpus; a nightly job fuzzes each target
for 15 minutes, and a failing input becomes a seed under `testdata/fuzz`.
Before a release the campaign runs each for hours. The fuzzer has no
timeout for an input, and goroutines of a bubble that wait on a mutex are no
deadlock to synctest, so an input that hangs so would run until the
fuzzing time ends and pass: each input arms a minute of real time
(`HangAfter`), past which it panics and the fuzzer records it; one that
starts to hang in the last minute is lost when the time ends. A fuzz
worker's output is discarded, so the stacks go to a file first.

**Mutation testing, in two passes,** checks that a test fails when the code
changes, which coverage cannot: a line that runs but whose effect nothing
checks. gremlins flips operators (arithmetic, comparisons, `++` and `--`);
go-mutesting, through `scripts/mutate.sh`, turns statements into no-ops,
empties branches, forces an operand of `&&` true or of `||` false, and
mutates loops. Each reaches what the other cannot. A survivor gets a test
that kills it, or its code is deleted, or, when nothing observable changes,
it is marked equivalent with its reason. Neither pass removes a `defer` or
`go` statement, a `:=`, a send, a `return`, or a statement directly in a
`select` case, so `defer n.settle(peer)` and every deferred `Unlock` are
guarded by the invariant map's tests instead. Weekly, in CI.

**The model.** [`spec/`](../spec/) models two nodes linking and counting
their sessions, in Quint, checked by TLC over its whole state space within
its bounds (two incarnations each, three links): one link per direction
with ends that close apart, `epochs`, `newest`, `lastIn`, `settling`, a dial
under way, `Disconnect`, `Membership` reporting a peer gone, restarts, and
one monitor, one call, or two messages. Each action is named after the Go
function it stands for, and a change to one of those functions changes the
model in the same pull request. Its properties are I01 (`InOrder`), I08
(`Agreement`, `NoStaleOut`), I09 (`Fenced`), I30 (`NoLostCall`) and I21
(`NoLostDown`); each has a witness, a state it must reach, so none holds
vacuously. A model that cannot find a bug already known is not checking
enough, so four variants take a fix out and must fail: without the counts
on both ends, without `lastIn`, without the wait on `settling`, and with the
fence lifted. Quick checks run on every push, the full TLC run (about
45 minutes on 4 workers) weekly.

**The stress run and coverage.** Nightly, the whole suite runs 25 times on
1, 2, 4 and 8 CPUs under `-race`, where flakes show and where a lock taken
in the wrong order would deadlock. Run by hand over `proctest` before
v0.1.0, it found a race in `Node.Stop` (I28). Coverage of the package and of
`proctest` is 100% of statements, every one, not a rounded total: a new
branch with no test is a branch nobody has read.

## How speed is judged

`bench_test.go` measures, on one node and between two:

- calls, one at a time and in parallel, in memory and over loopback TCP;
- streams whose sender stays at most 1, 16 or 256 messages ahead of its
  receiver (`LocalSendWindow`, `RemoteSendWindow`);
- events with 256 bytes of data, with and without a trace context and
  with and without no-op send and receive hooks (`Traced`);
- eight senders to one process (`FanIn`), and 8 or 64 senders to a
  process each, sharing one link between nodes and a total of 128 or
  1,024 messages in flight (`Pairs`);
- how long a message takes from `Send` to `Receive` and from its scheduled
  time to `Receive`, in bursts of 1, 16 or 256 scheduled at 160,000
  messages/s, with the actual gaps and lateness of the bursts (`Latency`);
- floods (`LocalSend`, `RemoteSend`), and a backlog received (`Receive`).

The [Linux baseline](PERFORMANCE.md) adds four workloads in
`workload_test.go`: a call behind a burst to another process, recovery
after a mailbox fills, a bounded receiver driven past capacity and a peer
lost while local calls run. Read `ns/op` as elapsed time per operation,
not CPU time. On Linux and Darwin `cpu-ns/op` charges the whole process,
including the driver and both nodes, user and system time.

**A flood is a guard, not a judge.** Its sender outruns its receiver, whose
queue grows as long as it runs: overload, which a program in production
treats as an incident. Which side keeps pace decides how fast it goes (see
[Snapshots](#snapshots)), so a few nanoseconds anywhere flip it, and one
build took from 52 to 67 ns a local message in a day's runs on one
machine. Code that is harder to read is kept for what it gains on calls,
windows, `Traced`, `FanIn`, `Pairs` or `Latency` under Linux, where
programs run; a flood may not grow more than a tenth slower, nor allocate
more. `scripts/bench.sh OLD NEW` runs the two builds in turn, under the
host's OS and under Linux in a container on it, and prints benchstat's
comparison of each. Each round reverses the order. Set `BENCH_OUT`
to a new directory to keep the samples.

Before changing the runtime, name the workload, the useful work and the
cost to reduce. Measure the same build repeatedly and run a control without
the suspected constraint. For added complexity, look for a gain of at least
10% beyond the run-to-run noise, or a specific resource or latency problem
resolved. Check it on a fresh run and check a workload not used to choose
the change. Count refusals, queued work and memory left after the drain:
moving the wait or throwing work away is not a speedup.

## What was rejected, and why

| Idea | Seen in | Why not |
|---|---|---|
| Own TCP protocol | ergo, GoAkt, Hollywood (dRPC) | The point is a transport the application owns and its operators know: a gRPC server with its TLS, interceptors and tooling, shared with the service's other APIs. Akka went the same way, deprecating its ClusterClient for gRPC |
| One stream for both directions | — | Two nodes dialing at once race for it, and settling the race takes a tie-break both must agree on; one stream per direction needs none |
| One monitor = one stream | — | Loses message-before-`Down` ordering, and costs a goroutine per monitor |
| Priority mailbox queues | ergo (4 queues), GoAkt | Inspection runs inside `Receive` instead; `Down` must stay in order with messages; an exit comes before queued mail ([An exit comes before queued mail](#an-exit-comes-before-queued-mail)); and a process owns its receive loop, so it can drain its mailbox and choose, or poll a channel that a process of its own fills, which a framework that calls handlers cannot |
| A call that brings a watch, a remote `spawn_monitor` | Erlang's `spawn_request` (OTP 23) | It took a field each way on the wire, a watch state on every open call and the locks of two processes at once, to close a gap a supervisor on the child's node does not have: a caller monitors what the call names, and hears `noproc` if it exited first |
| Two-way links | Erlang/OTP | A one-way link is a monitor on the wire and needs no agreement between nodes; Erlang needed unlink ids and acknowledgements (OTP 23) to settle the races two-way links have |
| Mailboxes that block when full | GoAkt | A full mailbox would stall the shared link for everyone; a link's queue is per peer and can be bounded, and a mailbox's bound refuses instead |
| Metrics per PID | GoAkt | Cardinality: `Hooks` get a process's label, the key metrics aggregate by, and a PID's own numbers are in `Processes()` |
| gob, a custom codec | the first prototype | protobuf is already the service's contract; a body travels as its full name and bytes, and generated types register themselves |
| A send acknowledged once it is queued | ergo `SendImportant` | A `Call` is that round trip already: a callee that is gone or full answers `ErrNoProc` or `ErrMailboxFull`, and never saw the request; a `Monitor` reports a missing target as `Down{noproc}`. An ack confirms a mailbox, not that the message was handled |
| Delivery beyond at-most-once in the core | Akka Reliable Delivery, GoAkt | Every send would pay for a store and acknowledgements most do not need, and both made it a layer one opts into. It belongs in an extension, which `LinkError.Unsent` tells what is safe to send again |
| One membership across installations | Orleans multi-cluster (removed in 3.2), Akka ClusterClient (deprecated in 2.6) | Two installations are operated apart: a registry spanning both needs agreement over a network neither side controls. The boundary is `Admit`, a `Policy` and `DialOptions` by peer |
| Lifting the incarnation fence, on `Disconnect` or when `Membership` reports the newest gone | — | It loses a `Down`: after a lift any incarnation counts as restarted and its count is taken as it comes, forgetting a session that ended. See [The fence never lifts](#the-fence-never-lifts) |
| Refusing a link held across the lift, instead | the first fix tried for the lost `Down` | Other traces lose a `Down`: TLC breaks `NoStaleOut` in 9 steps and `NoLostDown` in 12 |
| Opening `Target`, so global names live wholly outside the core | the audit before v0.1.0 | An address of a name would resolve once or box on every send, and `Down.Name` and `Unlink` by name would be lost |
| Two taps, `Hooks` and `Subscribe` | — | Every event would be a hook call with the same data |
| `Hooks` as an interface, `NopHooks` to embed and `JoinHooks` to combine | v0.1 | A method added broke every tap that did not embed `NopHooks`, and every tap's nine methods ran on each event, set or not |
| A tap attached at run time (`Node.Tap`) | the audit before v0.1.0 | An atomic load on every hooked path; not before a user needs it, as `Config.Hooks` lists several taps fixed at `NewNode` |
| `StaticResolver` with a `Watch` method, one value for both | the audit before v0.1.0 | `Config.Membership = proc.StaticResolver(peers)` reads wrong; `StaticMembership` is its own type |
| Apalache, or Quint's random simulator, as the model's checker | the first model's trial | Apalache took 468 s for 6 steps where TLC covered the whole three-link space in 107 s; the simulator missed a bug TLC finds in seconds |
| One mutation tool | a trial of both before v0.1.0 | On one tree gremlins and go-mutesting left survivors on 41 and 151 lines, 13 of them shared: each reaches what the other cannot |

## Open work

What belongs to the core and is not done, roughly in order:

- **Forgetting a quiet peer name.** A node keeps `newest`, `epochs` and
  `lastIn` for every peer name it meets (see [The fence never
  lifts](#the-fence-never-lifts)). They could be forgotten once a name has
  had no link either way, no dial, no inbound link held in `admitIn`, and no
  member record, for a while; but that lifts part of the fence, and the lost
  `Down` came from exactly such a lift with a link held in `admitIn`, so it
  is checked in the model first. The reconnect count is a statistic, not
  part of the fence, and could go when a session ends with no link left, at
  the price of `LinkInfo.Reconnects` starting over.
- **The model, further.** I02 to I07 as properties of their own (what
  `settling` orders within a mailbox needs mailboxes in the model); I13,
  I15, I22; `Membership` reporting a newer incarnation up; a third node;
  refs reused across incarnations; liveness under fairness (a monitor of an
  ended target fires, a call returns, `settling` returns to zero, the
  counts agree once the network is quiet). And a replay of the model's
  traces against two real nodes, so that CI, not review, holds the model and
  the code to each other.
- **One bound for a link's queue.** `MaxQueuedBytes` counts message
  bodies; counting each envelope's size instead, which `fits` already
  bounds for the sends, calls and replies that go through `encode`
  (`sizeBound`), would cover floods of small envelopes, and `MaxQueued`
  could then go; exits, watches and `Down`s would need it too.
- **Message size limits told to peers**, as ergo's handshake does: a node's
  `Hello` would carry what its server takes, and a sender would check each
  peer's. Deferred: the node cannot read its server's limit, and the
  default, 4 MiB on both sides, agrees.
- **More streams per peer**, split by sender, should one stream per
  direction show head-of-line blocking (Partisan's case for channels); each
  sender's order is kept within its stream.
- **Smaller things.** A status this node does not know reads as a
  `RemoteError` whose text is the reason, which is harmless but could be a
  protocol error; a dead letter of a link that broke decodes the message's
  body even with no hook to see it.
