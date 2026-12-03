# proc: design

`braid.services/proc` gives goroutines Erlang-style processes over gRPC. A
node is one gRPC service, `braid.proc.v1.Node`, on a `*grpc.Server` the
application owns, beside its other services. A process is a goroutine with
a typed mailbox, addressed by a PID or a name, and `Send`, `Call`,
`Monitor`, `Link` and `Exit` work the same whether the target runs in this
binary or on another node.

This is the model of the package: how each part works, and why it was
chosen over what Erlang/OTP, ergo, Proto.Actor, GoAkt, Hollywood and Akka
do; what left the package, and for where; what was rejected; what is open.
[`INVARIANTS.md`](INVARIANTS.md) lists what the package promises, a
section each (`I01`, `I02`, ...), with where the code keeps it and the tests that
fail when it breaks; this document cites those IDs. [`spec/`](../spec/) is
the formal model of links and sessions. `CLAUDE.md` has the working detail
for a change, and [`CHANGES.md`](../CHANGES.md) what changed since
floatdrop/grpcproc v0.17.0, whose design document this one grew from.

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
  [the fence never lifts](#the-fence-never-lifts-s1-d12-d13),
  [backoff](#a-failed-dial-backs-off), [queues](#queues-are-per-peer-and-may-be-bounded),
  [stopping](#a-graceful-stop-flushes-first), [versions](#the-protocols-version)
- [Links, monitors and exits](#links-monitors-and-exits)
- [Delivery and errors](#delivery-and-errors)
- [Admission](#admission)
- [Discovery interfaces](#discovery-interfaces)
- [Observability](#observability)
- [proctest](#proctest)
- [How correctness is checked](#how-correctness-is-checked)
- [What was moved out of the core](#what-was-moved-out-of-the-core)
- [What was rejected, and why](#what-was-rejected-and-why)
- [Open work](#open-work)

## Principles

| Principle | What it means |
|---|---|
| **The caller owns the infrastructure** | proc opens no listener, reads no environment and sets nothing of the program's (I25). The application brings its `*grpc.Server`, credentials, discovery, `slog` logger and lifecycle; proc registers one service on that server. |
| **Errors at construction, none in the hot path** | `NewNode` refuses a bad `Config`; a local `Send` allocates nothing and never panics (I19). |
| **Only what must be in the core is** | A thing stays in `proc` if peers must agree on it (the wire, the handshake), or it cannot be built outside on the public API, or almost every program needs it. Anything else is an extension in a repository of its own, with a hook here if it needs one (see [What was moved out](#what-was-moved-out-of-the-core)). |
| **The standard library, gRPC and protobuf** | Nothing else is required. Whatever needs another dependency (etcd, OpenTelemetry, PostgreSQL) is an extension behind an interface this package defines. |
| **Every promise is written down and checked** | Each is a section of `INVARIANTS.md` with a test that fails when the promise is broken on purpose; the fuzzers, two passes of mutation testing and a model checked with TLC check the rest (see [How correctness is checked](#how-correctness-is-checked)). |
| **Introspection is part of the API** | Snapshots come in a stable order, so a test asserts on them and a tool renders them: `Processes` by PID, `NodeInfo.Links` by peer name with the outbound link first, `Members` by name. |

## The shape at a glance

```go
node, err := proc.NewNode(proc.Config{
	Name:        "orders-1",
	Resolver:    resolver,           // required: a node name to the address its gRPC server listens on
	Admit:       proc.AdmitTLS(nil), // required: a peer's certificate must name its node
	Membership:  membership,         // optional: which nodes are alive; proc.StaticMembership for a fixed set
	DialOptions: []grpc.DialOption{grpc.WithTransportCredentials(creds)},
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
| `proto/braid/proc/v1` | the wire: `proc.proto`, Go package `procv1` |
| `proctest` | clusters over bufconn: `New`, `Partition`, `Heal`, `Kill`, `Restart` |
| `internal/testpb` | the tests' messages, `braid.proc.test.v1` |
| `spec/` | the model of links and sessions, in Quint |
| `docs/` | this document and the invariant map |

The package's files, each one concern:

| File | What it holds |
|---|---|
| `node.go` | `Config`, `Node` and its lock order, `NewNode`, `Start`, `Stop`, `Disconnect`, `Dial`, the registry, the node's `SendTo`, `CallTo` and `Exit` |
| `membership.go` | `Resolver`, `Membership` and their static forms, `Members`, and what a node does with the `Membership`'s events |
| `link.go` | `protoVersion` and the handshake's metadata keys, the outbound link and its writer, the inbound link and `serveLink`, which reads it |
| `dial.go` | `getOut`, the backoff, `finishDial`, `dial` and `handshake` |
| `session.go` | the fence (`stale`, `meet`), `supersede`, `admit`, a link's loss either way, `settling`, a peer declared down, the link events |
| `send.go` | sends and exits, and the routing of answers (`routeOrCut`) |
| `dispatch.go` | what arrives: `deliver`, and `dispatch` of a peer's envelopes |
| `call.go` | calls both ways: a pending call, an open call, `Reply` |
| `callwatch.go` | the watch a call asks for: `WatchedBy`, `Msg.Watch` |
| `watch.go` | monitors and links, their `Down`s and exit signals, `Wait` |
| `wire.go` | an envelope's limits and encoding, and the text that travels |
| `process.go` | `Process`, spawn options, `Spawn`, a process's run and its end |
| `mailbox.go` | `Msg`, `Receive`, and the busy clock |
| `addr.go` | `Addr[M]`, typed `Send` and `Call`, `Caller`, metadata |
| `pid.go` | `PID`, `Name`, `Target`, `Ref`, `Down`, `Exited`, `Metadata`, reasons, the errors |
| `queue.go` | the mailbox's and a link's queue |
| `admit.go` | `AdmitAll`, `AdmitTLS`, `Op`, `Policy` |
| `names.go` | `Global` and `Names` |
| `hooks.go` | `Hooks` and what they are given, `NopHooks`, `JoinHooks`, `NodeID` |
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
a different process: delivery looks a process up by incarnation and ID, and
one of another incarnation is no process (I22). It gets `Down{noproc}`, a
call `ErrNoProc`, a message a dead letter, never delivery to a stranger. A
reply to a call an earlier incarnation of this node made is dropped, since
the new incarnation reuses its refs. Erlang has creation numbers for the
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
node's life, is the subject of [The fence never lifts](#the-fence-never-lifts-s1-d12-d13).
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
`SendTo`, `CallTo`, `Monitor`, `Link`, `Unlink`, `Exit`, `Wait`, and
`AddrOf`, whose address sends and calls by the name. A name no one holds, or
a node without `Names`, is a process that does not exist: a call fails with
`ErrNoProc`, a monitor gets `Down{noproc}`, a link ends its linker with
`noproc` (or gives it an `Exited`), and a message is a dead letter. `Lookup`
must not block, since a process's `SendTo`, which resolves through it, takes
no ctx.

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
they are built on `Node.Wait` (release on exit) and `Exit` (end the holder
on loss), and are for `braid.services/names`, a repository to come, with
etcd as a backend (see
[What was moved out](#what-was-moved-out-of-the-core)). A store that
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
func (a Addr[M]) CallMonitor[R proto.Message](ctx context.Context, from Caller, req M) (R, Ref, error)
func (a Addr[M]) CallLink[R proto.Message](ctx context.Context, from Caller, req M) (R, error)

func (p *Process[M]) Receive() (Msg[M], error)
func (p *Process[M]) ReceiveTimeout(d time.Duration) (Msg[M], error)
func (p *Process[M]) SendTo(to Target, m proto.Message) error          // untyped; no ctx
func (p *Process[M]) CallTo[R proto.Message](ctx context.Context, to Target, req proto.Message) (R, error)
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
func (m Msg[M]) Deadline() (time.Time, bool)                // when the caller stops waiting
func (m Msg[M]) Context(parent context.Context) (context.Context, context.CancelFunc)
func (m Msg[M]) Watch(pid PID) error                         // a CallMonitor's watch, on a process that runs
```

`M` is whichever fits: a generated `oneof` wrapper (one contract per
process), a marker interface of the application's that several generated
types implement, or `proto.Message`, the untyped process.

**The address sends, and takes the sender.** A typed send or call goes
through the address, whose `M` fixes the type; the node and the process
have only the untyped `SendTo` and `CallTo`, so there is one way to write
each send. `Addr.Send` and `Addr.Call` take the sender as a `Caller`, the
`*Node` or a `*Process`: an interface cannot declare a generic method, so
the address calls, and `Caller` has one unexported method, so only this
package implements it. Who sends matters: a process's send carries the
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

**`Receive` belongs to the process's goroutine.** Other goroutines may send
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
type carrying a field and every handler copying it. `Hooks.OnSend` and
`OnReceive` may rewrite it. Replies carry none.

**Exit reasons:** `normal` for a function that returned nil, the error's
text for one that returned an error, `panic: …` for a panic (logged with its
stack), `goexit` for one that called `runtime.Goexit` (`t.FailNow`, say),
`shutdown` for one that returned the error `Receive` gave it as its node
stopped, the reason given to `Exit` whatever the function returned, and a
linked target's reason, `noproc` and `noconnection` included.

### Remote spawn: a call that brings a watch

Locally, `SpawnMonitor` places its monitor in the critical section that
admits the child, so no exit is missed however soon it comes. Across nodes
an application could only start a child by a call and monitor it after the
answer: a child that exited in between was `noproc`, the answer for a
process that never was, so a spawn that failed could not be told from one
that started and ended. Erlang had the same gap until OTP 23's
`spawn_request`. On the wire a link is a monitor, so a remote spawn with a
monitor and one with a link are one feature here.

```mermaid
sequenceDiagram
    participant P as process p on a
    participant A as node a
    participant B as node b
    participant S as process s on b
    P->>A: CallMonitor(ctx, s, start a child)
    A->>B: CALL ref, watch = true
    B->>S: the call, with the watch pending on it
    Note over S: Spawn(child, WatchedBy(m)): the watcher is placed as the child is admitted, before it runs
    S->>B: Reply(child's PID)
    B->>A: REPLY ref, watched_id = the child
    Note over A: a monitor of the child for p, under the call's ref
    A->>P: the reply, and the Ref
    Note over A,P: a Down that came before the reply is delivered after it, with the real reason
```

- **A call is the request.** The core has no factories and no spawn
  service: whatever answers a call on the target node spawns, a supervisor
  or an application's placement process. The caller asks for a watch with
  `CallMonitor` or `CallLink`, which sets `watch` on the call; the watch's
  ref is the call's. The callee spawns with `WatchedBy(m)`, which places the
  watcher on the child in the critical section that admits it, or places it
  on a process that runs with `m.Watch(pid)`. The reply names the process
  (`watched_id`), which the caller's node turns into a monitor, or a link.
- **A `Down` that comes before the answer waits for it**, and is delivered
  once the answer is taken: in order with what the child sent, and with the
  real reason. A link that breaks between the answer and the caller taking
  it is a `Down` with `noconnection`: the watch worked.
- **Only an answer that is not an error brings the watch.** The callee takes
  its watcher back when it answers with an error, or exits with the call
  open; the caller drops a pending watch when the call fails, its ctx ends,
  or the reply is of a type it cannot take. A spawn that failed is an
  error, a child that started and exited a `Down`. A callee that places no
  watch answers with none, and the `Down` comes at once, with `noproc`.
- **Only a process can watch.** `CallMonitor` from the node fails before it
  sends: nothing receives a `Down` for a node.
- **The call is at most once.** A caller whose answer is lost holds no
  watch, and the child may have started; its watcher then stays on the child
  until it exits, and its `Down` is dropped.

## Wire protocol

### One service, one method, flat envelopes

```proto
service Node { rpc Link(stream Frame) returns (stream Frame); }

message Frame { repeated Envelope envelopes = 1; }   // everything queued since the last write

message Envelope {                                   // one flat message, decoded cheaply
  Kind kind = 1;                                     // hello, send, call, reply, monitor, demonitor, down, exit
  uint64 from_incarnation = 2; uint64 from_id = 3;   // on the node that opened the link; a reply sends no from_id
  uint64 to_incarnation = 4;   uint64 to_id = 5;     // on the node that accepted it
  string to_name = 6;
  uint64 ref = 7; Status status = 8; string reason = 9;
  string body_type = 10; bytes body = 11;            // the message's full name and its encoding
  Hello hello = 12;
  int64 timeout_nanos = 13;                          // a call's time left, not its deadline
  map<string, string> metadata = 15;                 // trace context, tenant ...
  bool watch = 16; uint64 watched_id = 17;           // a call's watch, and the process its reply placed it on
}

message Hello { string node = 1; uint64 incarnation = 2; uint32 version = 3; uint64 session = 4; }

// Status: OK, ERROR (the handler's error, in reason), NOPROC, TYPE, MAILBOX_FULL.
```

What an envelope carries, and why:

- **A frame per write.** A link's writer sends everything queued since its
  last write as one gRPC message, split at 1 MiB or `Config.MaxMessageSize`,
  whichever is less; an envelope larger than that goes alone. Under load
  many envelopes share gRPC's per-message cost; at low load a frame holds
  one envelope and nothing waits.
- **No node names.** Every envelope on a link goes from a process of the
  node that opened it to one of the node that accepted it, so PIDs travel as
  incarnation and ID, and the reader fills the node names in.
- **Bodies are `proto.Message`**, sent as the type's full name and its
  encoding, and decoded through protobuf's global registry: generated types
  register themselves, so there is no registration step. A message whose
  body's type the receiver does not know, or that does not decode, is a dead
  letter with reason `type`; a call of one is answered `STATUS_TYPE`, which
  its caller gets as `ErrType`.
- **Calls ride the same link**, matched by `ref`, never as separate unary
  RPCs, so they cannot overtake or be overtaken by messages from the same
  sender.
- **A call carries its caller's time left**, as gRPC's `grpc-timeout` does,
  not its deadline, so clocks need not agree: counted again on arrival, the
  callee's deadline is the caller's or a little later. It is taken once the
  link is known, at least 1 ns for a deadline that just passed. The callee
  sees it as `Msg.Deadline`, and `Msg.Context` ends then. It is not applied
  to the callee's own sends and calls, as metadata is; cancellation does not
  travel, only the deadline.
- **Every field has a reader.** Fields are kept only where the receiving
  node reads them: a reply's `from_id` is not sent, since a reply names its
  process through `watched_id`, and a full mailbox has its own status rather
  than a reason the receiver had to compare. `message PID` is in the proto
  for applications' and extensions' own messages; the node protocol never
  sends it.

### The handshake

The dialer opens the `Link` stream with its identity in the request
metadata: `braid-node`, `braid-incarnation`, `braid-version` and
`braid-session` (its count of ended sessions with the server, see
[Sessions](#sessions-are-counted-on-both-ends)). The server judges it before
it answers, in this order:

| Check | Refused with |
|---|---|
| the protocol version is this node's | `FailedPrecondition` |
| the name is not empty, not the server's own, valid UTF-8 and at most 16 KiB | `InvalidArgument` |
| the session count is at most `MaxUint64/2`, which no node reaches (S5) | `InvalidArgument` |
| `Config.Admit` admits it, and gives the `Policy` for the link | `PermissionDenied` |
| it is not an incarnation older than the newest the server has seen (I09) | `FailedPrecondition` |

Then the server sends one frame holding a `Hello`: its name, incarnation,
version, and the larger of its own count of ended sessions and the dialer's,
its own taken as 0 for an incarnation it has not met before. After that it
only reads. The dialer checks that the frame holds exactly one `Hello`, of
its version, naming the node it dialed, with a count no larger than
`MaxUint64/2`. It takes the server's word for its name: that the server is
that node is for the dial's credentials (see [Admission](#admission)).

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
| a process name | one that could not travel is refused by `WithName`, so no process holds it; addressed anyway, it travels as no name, and the peer answers as for a process that does not exist, never as for another one |
| a node name, a member's text | a peer whose name cannot travel gets no link; a member whose name, address or metadata cannot is not listed in `Members` |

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
    B-->>A: Hello (node, incarnation, version, sessions ended)
    Note over A: version, node, count: which session this link belongs to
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
    B->>Q: queued: Msg with Body, Deadline and Metadata
    Q->>B: Reply(resp, err), now or later
    B->>A: REPLY ref: OK or ERROR, or NOPROC, TYPE, MAILBOX_FULL answered by the node
    A->>P: resp, or RemoteError, ErrNoProc, ErrType, ErrMailboxFull
    Note over P,A: ctx done first: ctx.Err(), and the call may have been handled
```

A call is answered once, with the answer to its own request or an error
(I30): its ref keys the caller's pending call and the callee's open calls,
and whichever answer takes it first is the only one.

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
longer holds, for good. FuzzScenario found that lost `Down` in the old
repository, and the model finds it again without the counts (`noCounts`
breaks `NoLostDown` in 13 steps).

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
count to 0, and the two ends would compare their counts the wrong way round
(S5). No node counts anywhere near it, so a handshake that counts more than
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
  after newer ones: the model's `noLastIn` breaks `InOrder` in 16 steps, as
  FuzzScenario found in the old repository.
- Refused, what it carries is never read. If the server's count has grown
  past the one the refused link's `Hello` named, that session has ended on
  both ends, and the peer failed what it sent on it. Otherwise the peer may
  still wait on it, so the server ends the session as if the link had
  broken: the peer's calls on it fail and its monitors fire, at the cost of
  a session ended for nothing when the peer sent nothing on it.

### One session after another: `settling`

A change to a peer's links decided under the node's lock is counted in
`settling` until it is carried out: a teardown until the peer is declared
down, a new inbound link until its session's start is announced. A new link,
either way, waits until none is under way: `serveLink` before an inbound
link goes in, `admit` before a dial's link does (I04). So nothing the new
session carries overtakes the old session's `Down`s, and the old session's
end fails nothing that went on the new one: `nodeDown` matches by peer name,
and without the wait it would drop the watcher a new monitor had just put on
the new link (the model's `noSettling` breaks `NoLostDown` in 12 steps).
Every count has its settle, even if a hook panics (I05), or the peer's next
link would wait for ever.

For the same reason a call or a watch of a peer's process is recorded only
once `getOut` has returned the link it goes on (I10): a session that ends
while it waits for a dial is not the one it went on, and that session's end
must neither fail nor fire it.

### The fence never lifts (S1, D12, D13)

floatdrop/grpcproc v0.17.0 forgot the newest incarnation of a peer on
`Disconnect`, and when `Membership` reported it gone, so that an older one
could link again: an operator's way to let a node with a lower incarnation
back in. The model of Phase 0 found that this loses a `Down` (S1), and the
path was then confirmed in Go:

1. An inbound link from A waits in `serveLink` on B for `settling`, its
   `Hello` sent; its staleness was judged before the wait.
2. B calls `Disconnect(A)`: it takes the links, counts one more ended
   session, and forgets `newest[A]`.
3. The held link resumes. `supersede` judges it again, and with `newest[A]`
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
- **Keeping the fence** on `Disconnect` (D12) holds every property of the
  model over the whole three-link space. `Membership`'s lift has the same
  hole: the two ways of keeping it lose a `Down` in 12 and 16 steps, each
  through a report that a live incarnation is gone, which a lease that
  expires during a partition gives. Keeping the fence there too (D13) holds
  every property.

So nothing lifts the fence (I09; the model's `Fenced`, and `forgetNewest`,
v0.17.0's `Disconnect`, breaks `NoLostDown` in 17 steps). `Membership`
reporting the newest incarnation gone drops its links and keeps it; an older
incarnation reported up is ignored, and not listed in `Members`, since
nothing could link with it.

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

### An answer that cannot go back cuts its link

A peer waits for replies and `Down`s over its own link to this node, which
stays up when this node cannot reach it back, so it would never learn that
one was lost: a call that never returns, a monitor that never fires. So a
reply or a `Down` that cannot be routed ends the link its request came by,
with a status that says this node cannot reach the peer back (I13): the
peer sees this node as unreachable, as Erlang's single connection would,
and its calls fail and its monitors fire. The link cut is the one the call
or the watch came by, which each remembers (`via`): one that has replaced
it since belongs to a session that is owed nothing.

### A link ends as its reader's `Recv` says

The inbound handler never selects on its stream's context: it reads until
`Recv` fails. A stream the peer half-closes, as `Stop` does, ends with
`io.EOF` after every frame; one the peer cancels may lose frames gRPC had
already buffered, since gRPC's server may return the cancel from `Recv`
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
gets `Down{noconnection}` at once, and a reply or a `Down` that cannot go
cuts the link its request came by (above). The wait starts at a 32nd of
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
that are still up. It waits for the `Membership`'s watch to end. Then every
outbound link flushes and half-closes at once, and each is waited on until
its peer ends the stream or the ctx ends, so a peer that never ends its
stream holds its own link to the deadline, not the others. It closes the
inbound links, waits for every session start still being announced, fails
with `ErrNodeStopped` the calls still waiting on a peer and those its
callers still wait on a process that outlived the wait (they may have been
handled), and waits for dials in flight, whose links it discards. `Stop`
announces no session's end, and, unless ctx cut its waits short, no hook
runs on the node's goroutines once it returns (I11): a process that outlives
a cut `Stop` still runs `OnExit` when it ends. It returns ctx's error if ctx
cut any of these waits short.

### The protocol's version

The handshake carries `protoVersion` both ways, and a node refuses a peer of
another. A change to `proc.proto` or to the handshake's metadata keys bumps
it, and a test holds the two together: it hashes the node protocol's
descriptor and the keys, and fails until the version is bumped and the new
hash recorded, or, for a change that leaves the bytes peers send as they
were (a comment, a rename), the hash added under the same version (I27).
The release notes say whether nodes of the last release and the new one can
share a cluster.

`protoVersion` is 1, and stays 1 until v0.1.0, the first release to speak
it: no node of an earlier version 1 exists, so until then a change to the
wire replaces version 1's hash rather than bumping it (D8).

The wire counts its versions from 1, and refuses floatdrop/grpcproc's nodes
whatever their version: they serve `grpcproc.v1.Node` and this package
serves `braid.proc.v1.Node`, so a dial either way finds no service it knows
and fails with `Unimplemented`. Nothing is registered under a name the old
module uses, so the two can be linked into one binary, as a bridge between
an old cluster and a new one would be.

## Links, monitors and exits

**A monitor fires at most once, and exactly once for a target that ended,
does not exist, or cannot be reached** (I21): with the target's exit
reason, `noproc`, or `noconnection`. `Demonitor` takes it back; a `Down`
already in the mailbox stays there.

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
  incarnations, ordering behind the target's last messages.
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
  of another node links to a child with `CallLink`.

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
mailbox is full is a dead letter, counted in `NodeInfo.DeadLetters` and
passed to `Hooks.OnDeadLetter`, as are messages queued on a link that broke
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
| `ErrNameTaken`, `ErrNotCall` | a name held by another process; a `Reply` or a watch for a message that is not a call |
| `*ExitError` | the cause of a process's context when it was asked to exit, or a linked process exited: `Reason` |

**Silence is the application's to notice.** gRPC keepalive on both sides
(client `keepalive.ClientParameters`, server `keepalive.ServerParameters`)
turns a silent partition into a stream error; proc does not set it, the
application's gRPC configuration does, in `Config.DialOptions` and on its
server. `Membership` is the verdict for what keepalive cannot see.

## Admission

```go
type Op uint8 // OpSend, OpCall, OpMonitor (a link travels as one), OpExit
type Policy func(op Op, name string) bool

Admit func(ctx context.Context, peer NodeID) (Policy, error) // in Config, required; the peer's credentials are in ctx (grpc/peer)
func AdmitTLS(pol Policy) func(context.Context, NodeID) (Policy, error)
func AdmitAll(context.Context, NodeID) (Policy, error)
```

An admitted peer may otherwise ask anything of any process, `Exit`
included, which a process cannot trap: right for the nodes of one
installation, wrong for a partner's or a tenant's. So `Admit` both refuses
a link and, when it admits one, returns what the peer may ask over it
(I17).

| Rule | Why |
|---|---|
| **Required.** `NewNode` refuses a config without `Admit`. `AdmitTLS(pol)` admits a peer whose verified client certificate names its node exactly, as a DNS subject alternative name or an IP one of the address the name is, with no wildcard; `AdmitAll` admits every peer, for a network where whoever reaches the server is trusted | The node's service is mounted on the application's server, which may face more than the cluster. A peer is who its metadata says, so one admitted without proof may claim any node's name with a newer incarnation, and this node then refuses the real one for as long as it runs; it may also exit any process. Erlang asks for a cookie for the same reason; Proto.Actor checks nothing |
| **Of who dials.** A dialer checks that the server's `Hello` names the node it dialed, and takes its word for it; that the server is that node is for the dial's credentials: `DialOptionsFor(peer)` can give each peer's TLS a `ServerName` of the node's name | Server certificates commonly name hosts, not nodes, so proc does not check it itself |
| **One decision per link.** The `Policy` is kept on the inbound link and judges every request the peer sends on it; a nil one lets everything through. It runs on the goroutine that reads the link, so it should not block | Whether a peer may link and what it may do come from the same evidence, so they are one decision; two hooks would read the certificate twice and could disagree |
| **By the name of the process.** A request by name is judged by that name, one by PID by the name the process was spawned with, "" if none | A name is what a node offers others; a PID is not a capability, since incarnations and IDs can be guessed |
| **Refused is not there.** A refused call fails with `ErrNoProc`, a monitor or a link gets `Down{noproc}`, a message or an exit is dropped; this node counts a dead letter with reason `denied` | The peer learns nothing of what it may not reach, and nothing on the wire is added for it |
| **Answers always pass.** Replies and `Down`s answer what this node asked, a demonitor takes back what the peer placed; none is judged | A process here can call and monitor any process of the peer, whatever the peer may reach here |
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
type Member struct { Name string; Incarnation uint64; Addr string; Metadata map[string]string }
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
0 replaces any), this node among them once it is
reported: the input for placement by a member's metadata. A member whose
name is empty, or whose name, address or metadata is not valid UTF-8 or is
over 16 KiB, is left out with a warning, never listed with its text changed
(I20). `Hooks.OnMemberUp` and `OnMemberDown` run on the goroutine reading
the `Membership`, once `Members` shows the change, once per change; an
event that changes nothing runs neither (I32).

**`StaticMembership`** is the member list of a fixed cluster, as
`StaticResolver` is its address book, and one map may be both, unchanged
while a node uses it: its `Watch` reports each of its nodes up, in name
order, as incarnation 0, an incarnation not known, and none down. A program
without a discovery service then has `Members`, which lists every node of
the map, reachable or not; links still notice a dead peer by themselves.

**Publishing a node is the application's.** proc reads nothing it would
publish, so the address and metadata a node registers under go through the
discovery extension, after `Start` returns, and are withdrawn after `Stop`
returns: then, unless `Stop`'s ctx cut it short, the node's processes have
exited and their `Down`s have reached its peers, which see `shutdown`, not
the `noconnection` a withdrawal first would give them. `Member.Addr`
and `Member.Metadata` are what the `Membership` reports; proc reads neither.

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
	LastMessage   string // the proto full name of the last body taken
	Monitors      int    // held by this process
	Links         int    // held by this process
	Watchers      int    // processes monitoring or linked to this one
	TrapExit      bool
	Busy          time.Duration // not waiting in Receive since it started, waits in Call included
	BusyFor       time.Duration // since its last wait ended or it took a batch; 0 while it waits
}

func (n *Node) Processes() []Info // ordered by PID
func (n *Node) Process(pid PID) (Info, bool)
func (n *Node) Info() NodeInfo    // ID, StartedAt, counts, dead letters, Links []LinkInfo
func (n *Node) Peers() []string   // nodes with a live link either way
```

**`Busy` is what saturation is read from.** Its growth between two
snapshots over the time between them is the share of that time the process
was busy, so a tool that polls has the rate without the node keeping a
history. Only a wait in `Receive` is not busy. The clock is read as a wait
starts and ends, and once per batch of queued messages rather than per
message. `BusyFor` counts from the later of the last wait's end and the last
batch: at least as long as the current message has taken.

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
if the ctx ends before the process takes the request, the error says how
long it has been busy, which is itself the diagnosis. This is how ergo's urgent queue behaves, without a second queue
in the API. It stays in the core because nothing outside can run code on a
process's goroutine between its messages.

### Hooks: the one tap

```go
type Hooks interface {
	OnSpawn(Info)
	OnExit(info Info, reason string)
	OnSend(s SendInfo, md Metadata) (Metadata, Done)       // before a send or call leaves its sender
	OnReceive(r ReceiveInfo, md Metadata) (Metadata, Done) // when a process takes a message, a Down or an Exited
	OnDeadLetter(from, to PID, body proto.Message, reason string)
	OnLinkUp(peer NodeID)
	OnLinkDown(peer NodeID, err error)
	OnMemberUp(m Member)   // Members lists it anew, or changed
	OnMemberDown(m Member) // Members lists it no more
}
type Done func(err error)
```

Every method runs synchronously on the goroutine doing the work, never
holding the node's lock or a process's (I23). It must be cheap, since that
work waits for it, and must not call back into the node: `OnDeadLetter` for
a peer's message runs on the goroutine reading its link, holding that link's
lock, which closing the link takes. `OnSend` and `OnReceive` return the
metadata to use from then on and a `Done` that closes what they started: a
send once handed to delivery, a call once it returns, the handling of a
message at the process's next `Receive` or its exit. A process remembers the
metadata of the message it is handling, after `OnReceive`, and its own sends
inherit it: that is how a trace propagates, `OnReceive` opening the handling
span and everything the handler sends its child, without the application
threading a context through every handler. `JoinHooks` combines several;
metadata threads through them in order and `Done`s run in reverse. Nil by
default: a nil check per message when unset. This is the shape of
`grpc.StatsHandler`.

`OnExit` runs before the process's watchers hear of the exit, so an observer
sees it before anything it causes, a supervisor's restart say. `OnSpawn`
runs before the process does; one that panics does not keep it from running
(I29): the panic goes on to `Spawn`'s caller.

**One tap, not two.** floatdrop/grpcproc also had `Node.Subscribe`, a lossy
channel of events. Every event was published at a site that also called the
matching hook with the same data, so a `Hooks` that publishes rebuilds it
exactly; `OnSend` and `OnReceive` rewrite metadata, which an event cannot.
`Subscribe` is to be built on `Hooks`, in inspect (see
[What was moved out](#what-was-moved-out-of-the-core)), and a program that
waited for a process's exit on it uses `Node.Wait`.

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
more gRPC services on each node's server), and `Conn` and `DialOptions`
reach a node's server from outside the cluster. Its nodes are admitted with
`AdmitAll`, get incarnations from a counter, so a restart is always newer,
and dial again at once after a failed dial (`DialBackoff` negative), so the
send right after `Heal` or `Restart` reaches the peer.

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
says so above its func (`// Guards I07.`), and `scripts/invariants.sh` fails
CI when an invariant has no guard or a guard names none. A new promise comes
with its section and a test.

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
Before a release the campaign runs each for hours.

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
fence lifted (S1). Quick checks run on every push, the full TLC run (about
45 minutes on 4 workers) weekly.

**The stress run and coverage.** Nightly, the whole suite runs 25 times on
1, 2, 4 and 8 CPUs under `-race`, where flakes show and where a lock taken
in the wrong order would deadlock. Run by hand over `proctest` in Phase 2,
it found S3. Coverage of the package and of `proctest` is 100% of
statements, every one, not a rounded total: a new branch with no test is a
branch nobody has read.

## What was moved out of the core

At the import, everything but the runtime stayed in floatdrop/grpcproc, to
become repositories of their own under github.com/braid-services, each
ported to `proc` once: `actor` (handler loop, supervisors, workers),
`pubsub`, `inspect` (the Inspector service), `groups`, `cron`, `leader`,
`saga`, `etcd`, `otel`, the CLI (`braidctl`), the protoc plugin
(`protoc-gen-braid`, with its `options.proto`), the benchmarks and the
documentation site. Those repositories come after v0.1.0, ported to it.
Then each exported identifier of the runtime was judged by the rule in
[Principles](#principles), with its users in this package and in those
extensions:

| What | Where it goes | Why |
|---|---|---|
| Claims of global names: `Process.Claim`, `Claim`, `ClaimOption(s)`, `WaitForName`, `KeepOnLoss`, `ClaimEvent(Kind)`, `NameClaim`, `NameLister`, `GlobalName`, `TakenError`, `ErrTaken`, `ErrNoNames`, `ReasonNameLost`, `ReasonNameConflict`, `Node.Names`, `ProcessInfo.Globals`; `proctest`'s store | `braid.services/names`: a store with watch, resolve, claim and list, the in-memory store, a claim tied to its process; etcd as a backend | Buildable on `Node.Wait` (release on exit) and `Exit` (end the holder on loss), which is what the core did; nothing claimed a name but tests, and the CLI's test cluster. The `Global` target stays, with `Config.Names` cut to `Lookup` (see [Global names](#global-names)). The release machinery left with it, and S3 with that |
| `Node.Subscribe`, `Event`, `EventKind` and its constants | inspect, built on `Hooks` | Every event was published where the matching hook was called with the same data; one tap is enough |
| `WithQuery`, `Node.Query`, `ErrNoQuery` | inspect: a registry by PID, filled from inside the process and emptied when `Wait` returns | Its function ran on the asker's goroutine; the core only stored it per process |
| `Node.SetLogLevel`, `ProcessInfo.LogLevel` | inspect: an `slog.Handler` keyed by the `pid` attribute | Buildable once the logger's attributes are part of the API; the field also reported `Info` for a process whose level was never set, whatever the node's handler said |
| `Process.SendAfter`, `Timer` | the application: `time.AfterFunc` and a send | They promised nothing beyond that; groups used them, and the `…After` methods the protoc plugin generates for a send-only rpc, which nothing called; `protoc-gen-braid` drops or rewrites those |
| `Config.CopyLocal` | the sender: `proto.Clone` before sending | No peer agreement, no internals, and almost no program wants a copy per local send; no user outside one test |
| `Registrar`, `Config.Registrar`, `Config.Advertise`, `Config.Metadata`, `NodeInfo.Advertise`, `NodeInfo.Metadata` | the application and the discovery extensions: publish after `Start`, withdraw after `Stop` | proc read none of it, and publishing around `Start` and `Stop` keeps the same order. `Advertise`'s documentation also said the address reached peers in the `Hello`, which has no address |
| `Node.Member` | `Node.Members` | Only tests used it |
| `Process.TrapExit()` | the process, which set it; `Info.TrapExit` | A getter of what the process set itself; only tests used it |
| `Export` | an example of a `Policy` ([Admission](#admission)) | Ten lines over the public `Policy`; one user, an example |
| `ErrNotLocal` | nowhere | Never returned |
| `LinkConnecting` | nowhere | Never reported: a link in a snapshot is up, or down with dials backed off |
| `ReasonKilled` | the extensions that use the word (inspect, otel) | proc never produces it |
| `ProcessInfo.Wakeups` | `Info.Received` | It always equalled `Received` |
| `ProcessInfo`, `ProcessState` | renamed `Info`, `State` | The package's name already says it; both names were free |
| `STATUS_NOPROC` with reason "mailbox full"; a reply's `from_id` | `STATUS_MAILBOX_FULL`; not sent | The in-band reason was for older peers, and there are none; nothing read a reply's `from_id` |

Kept, against the question whether they could leave: `WithInspect` and
`Inspect` (they run code on the process's goroutine), `Node.Wait` (the
extensions' "on exit", exact only in the core), call metadata (on the wire,
and inherited by a process's sends), `Hooks` (it rewrites metadata),
`Membership` (links are judged by it), `ErrNoProc` and `Process` (Erlang's
word, and the package's noun), `PIDFromProto` and `PID.Proto`
(extensions' protos embed `braid.proc.v1.PID`), and each remaining `Config`
field.

## What was rejected, and why

| Idea | Seen in | Why not |
|---|---|---|
| Own TCP protocol | ergo, GoAkt, Hollywood (dRPC) | The point is a transport the application owns and its operators know: a gRPC server with its TLS, interceptors and tooling, shared with the service's other APIs. Akka went the same way, deprecating its ClusterClient for gRPC |
| One stream for both directions | — | Two nodes dialing at once race for it, and settling the race takes a tie-break both must agree on; one stream per direction needs none |
| One monitor = one stream | — | Loses message-before-`Down` ordering, and costs a goroutine per monitor |
| Priority mailbox queues | ergo (4 queues), GoAkt | Inspection runs inside `Receive` instead; `Down` must stay in order with messages; and `Exit` cancels the process's context rather than wait in its mailbox, so no exit is stuck behind a backlog |
| Two-way links | Erlang/OTP | A one-way link is a monitor on the wire and needs no agreement between nodes; Erlang needed unlink ids and acknowledgements (OTP 23) to settle the races two-way links have |
| Mailboxes that block when full | GoAkt | A full mailbox would stall the shared link for everyone; a link's queue is per peer and can be bounded, and a mailbox's bound refuses instead |
| Metrics per PID | GoAkt | Cardinality: `Hooks` get a process's label, the key metrics aggregate by, and a PID's own numbers are in `Processes()` |
| gob, a custom codec | the first prototype | protobuf is already the service's contract; a body travels as its full name and bytes, and generated types register themselves |
| A send acknowledged once it is queued | ergo `SendImportant` | A `Call` is that round trip already: a callee that is gone or full answers `ErrNoProc` or `ErrMailboxFull`, and never saw the request; a `Monitor` reports a missing target as `Down{noproc}`. An ack confirms a mailbox, not that the message was handled |
| Delivery beyond at-most-once in the core | Akka Reliable Delivery, GoAkt | Every send would pay for a store and acknowledgements most do not need, and both made it a layer one opts into. It belongs in an extension, which `LinkError.Unsent` tells what is safe to send again |
| One membership across installations | Orleans multi-cluster (removed in 3.2), Akka ClusterClient (deprecated in 2.6) | Two installations are operated apart: a registry spanning both needs agreement over a network neither side controls. The boundary is `Admit`, a `Policy` and `DialOptionsFor` |
| Lifting the incarnation fence, on `Disconnect` or when `Membership` reports the newest gone | floatdrop/grpcproc v0.17.0 | It loses a `Down` (S1): after a lift any incarnation counts as restarted and its count is taken as it comes, forgetting a session that ended. See [The fence never lifts](#the-fence-never-lifts-s1-d12-d13) |
| Refusing a link held across the lift, instead | the first fix tried for S1 | Other traces lose a `Down`: TLC breaks `NoStaleOut` in 9 steps and `NoLostDown` in 12 |
| Opening `Target`, so global names leave whole | the Phase 3 audit | An address of a name would resolve once or box on every send, and `Down.Name` and `Unlink` by name would be lost |
| Two taps, `Hooks` and `Subscribe` | floatdrop/grpcproc | Every event was a hook call with the same data |
| A tap attached at run time (`Node.Tap`) | the Phase 3 audit | An atomic load on every hooked path; not before a user needs it, as `JoinHooks` covers several taps fixed at `NewNode` |
| `StaticResolver` with a `Watch` method, one value for both | the Phase 3 audit | `Config.Membership = proc.StaticResolver(peers)` reads wrong; `StaticMembership` is its own type |
| Wire compatibility with floatdrop/grpcproc | — | A fresh start: the wire was audited with the API and changed where it needed to; nothing is kept for an older peer, since there is none |
| Apalache, or Quint's random simulator, as the model's checker | the Phase 0 trial | Apalache took 468 s for 6 steps where TLC covered the whole three-link space in 107 s; the simulator missed a bug TLC finds in seconds |
| One mutation tool | the Phase 0 trial | On one tree gremlins and go-mutesting left survivors on 41 and 151 lines, 13 of them shared: each reaches what the other cannot |

## Open work

What belongs to the core and is not done, roughly in order:

- **Forgetting a quiet peer name.** A node keeps `newest`, `epochs` and
  `lastIn` for every peer name it meets (see
  [The fence never lifts](#the-fence-never-lifts-s1-d12-d13)). They could be
  forgotten once a name has had no link either way, no dial, no inbound link
  held in `serveLink`, and no member record, for a while; but that lifts
  part of the fence, and S1 came from exactly such a lift with a link held
  in `serveLink`, so it is checked in the model first. The reconnect count
  is a statistic, not part of the fence, and could go when a session ends
  with no link left, at the price of `LinkInfo.Reconnects` starting over.
- **The model, further.** I02 to I07 as properties of their own (what
  `settling` orders within a mailbox needs mailboxes in the model); I13,
  I15, I22; `Membership` reporting a newer incarnation up; a third node;
  refs reused across incarnations; liveness under fairness (a monitor of an
  ended target fires, a call returns, `settling` returns to zero, the
  counts agree once the network is quiet). And a replay of the model's
  traces against two real nodes, so that CI, not review, holds the model and
  the code to each other.
- **One bound for a link's queue.** `MaxQueuedBytes` counts message
  bodies; counting each envelope's encoded size instead, which `fits`
  already computes for every remote send and call, would cover floods of
  small envelopes, and `MaxQueued` could then go.
- **Message size limits told to peers**, as ergo's handshake does: a node's
  `Hello` would carry what its server takes, and a sender would check each
  peer's. Deferred: the node cannot read its server's limit, and the
  default, 4 MiB on both sides, agrees.
- **More streams per peer**, split by sender, should one stream per
  direction show head-of-line blocking (Partisan's case for channels); each
  sender's order is kept within its stream.
- **Smaller things.** A peer's `STATUS_UNSPECIFIED` reads as a
  `RemoteError` whose text is the reason, which is harmless but could be a
  protocol error; a dead letter of a link that broke decodes the message's
  body even with no hook to see it.
