# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the wire says whether nodes of the last release and the
new one can share a cluster.

## v0.7.0 (2026-12-19)

The wire is unchanged: nodes of v0.6.0 and v0.7.0 can share a cluster.

```sh
go get braid.services/proc@v0.7.0
```

### Breaking

- `Receive` and `ReceiveTimeout` report an exit, or the node's stop, before
  any queued mail, once. A process that returns the error leaves its mail
  unhandled: each message is a dead letter, each call fails with
  `ErrNoProc`. It used to handle what was queued first, under a `Context`
  that had ended. To move:
  - A message sent just before an `Exit` may not be handled. Send one that
    asks the process to finish instead, and let it return.
  - Nor may what a process sent last to one linked to it, as a worker's
    result to a parent that spawned it with `LinkChild`. Trap exits, or
    monitor the worker (`SpawnMonitor`).
  - A process that owes its queued messages something calls `Receive` again
    after the error, as many times as `Info.Mailbox.Depth` says or until it
    gets another.
  - A loop that takes any error of `ReceiveTimeout(0)` for an empty mailbox
    tells `context.DeadlineExceeded` from the exit.

## v0.6.0 (2026-12-15)

The wire is unchanged: nodes of v0.5.0 and v0.6.0 can share a cluster.

```sh
go get braid.services/proc@v0.6.0
```

### Breaking

- `Info` holds a slice, `Calls`, so two of them no longer compare with `==`,
  nor is one a map's key. Compare the fields that matter, its `PID` say, or
  both whole with `reflect.DeepEqual`.

### Added

- `Process.Accepts(m)` reports whether the mailbox takes messages of `m`'s
  type, even through `Self`. It does not check whether the process is alive
  or the mailbox has room.
- `Process.TrimMailbox()` releases an empty mailbox's buffers after a burst.
  Call it on the process's own goroutine. It returns false and leaves the
  mailbox alone if anything is queued.
- A snapshot of a process says whom it waits on: `Info.Calls` has the calls
  it is waiting on, oldest first and the 16 oldest at most, each a `CallInfo`
  with the process or the name called, the request's type and when the call
  began. `Info.Unanswered` is how many calls to the process it has not
  answered. A local call made by a process takes up to 6% longer for it, 43
  ns, and one made by a node no longer. A snapshot takes about 80 ns longer
  for each process that waits on a call.
- `Node.All` ranges over a node's processes, by PID, snapshotting each as the
  range reaches it: for a node of many, where `Processes` would hold a
  snapshot of every one.
- `Node.Mailboxes` says how many processes hold mail and how much, and which
  has the most items, which is nearest its `WithMailboxLimit` and whose has
  waited longest, each as it was when it was picked. It is cheap enough to
  ask every few seconds: 4 ms for 100,000 processes, and no allocation.

### Fixed

- A panic reading a process's returned error ends the process, not the
  program. A panic or `runtime.Goexit` preparing a reply no longer leaves
  the caller waiting: it gets `ErrNoProc`.
- New mail cannot keep `Receive` from reporting an exit or node stop.
  Mail already queued may still come first.
- A call answered with the wrong type reports `ErrType` to `OnSend`'s
  `Done` as well as to its caller.
- `Node.Info` counts a process as spawned as soon as it counts it as running.
- A first `Start` with its context already done fails even without a
  `Membership`.
- `proctest` honours `MaxMessageSize` above gRPC's 4 MiB default.

## v0.5.0 (2026-12-12)

The wire changed, to protocol 3: nodes of v0.4.3 and v0.5.0 cannot share a
cluster. Each refuses the other's links for their protocol version, so a
cluster moves to v0.5.0 all at once. A message takes fewer bytes, and
remote calls and streams are faster.

```sh
go get braid.services/proc@v0.5.0
```

### Breaking

- A link's server answers with a `Hello` of its own,
  `rpc Link(stream Frame) returns (stream Hello)`, rather than a `Frame`
  holding an envelope of kind `KIND_HELLO`. `procv1.Kind_KIND_HELLO` and
  `Envelope.Hello` are gone; code that serves or dials the `Node` service
  itself sends or receives a `*procv1.Hello`.
- An envelope names its processes by ID alone: `from_incarnation` and
  `to_incarnation` are gone, as a link joins one incarnation of each node. A
  node sends a peer nothing for another incarnation of it, and answers for
  that itself:
  - A process of an earlier incarnation, gone with it, is no process, as
    before, but the sending node says so, with no round trip. A message or a
    call to one is a dead letter (`noproc`) of the sender's node, in its
    `NodeInfo.DeadLetters` and its `OnDeadLetter`, not of the peer's.
  - A process of a later incarnation than the link reaches, as while a link
    to a node that has restarted is still up, may be running: a message or a
    call to it fails with a `LinkError` of `ErrNoConnection`, `Unsent`, and a
    watch fires with `noconnection`, where the old node used to say `noproc`.
- A link names each body type once, in the `body_types` of the first frame
  that carries one, and its envelopes give the type's number on the link from
  then on (`body_type`, which was `body_type_index`); no envelope has a
  type's full name. An interceptor that reads a link's frames and wants a
  body's type keeps the names its frames brought, in order. One that keeps a
  frame from the peer may now end the link, where it lost the frame's
  messages alone.
- An envelope leaves out what the peer knows: a reply sends no `to_id`, a
  demonitor no `from_id`, and a down one only for a monitor placed by name.
  `KIND_SEND` and `STATUS_OK` are 0, so a message sends no kind and an
  answered call no status; `KIND_UNSPECIFIED` and `STATUS_UNSPECIFIED` are
  gone.
- `Envelope`, `Kind` and `Status` are renumbered, with no gaps and nothing
  reserved.
- `Hello.version` is gone. A server refuses a dialer of another version
  before it sends a `Hello`, as every release has.
- `PID` moved from `braid/proc/v1/proc.proto` to `braid/proc/v1/pid.proto`.
  A `.proto` file that imports the first for it imports the second instead;
  its name, its fields and its Go type, `procv1.PID`, are as they were, so
  messages that hold one read as before. Go code generated from such a file
  before the move builds and runs as it is, but a gRPC reflection client
  cannot resolve its descriptor until it is generated again: so it is for
  the latest releases of actor, groups, inspect, leader, moq and pubsub as
  v0.5.0 comes out.
- `ReceiveInfo.Waited` is the wait of the batch a message was taken in,
  from when the batch's first item was queued until the process took that
  item, and the same for each message of the batch, rather than the
  message's own: the mailbox no longer reads the clock twice per message
  for a node with an `OnReceive` hook. It is exact for a batch of one, as a
  process that keeps up takes; a later message of a batch is overstated by
  up to how long the batch took to fill, and understated by up to how long
  the process spent on the messages before it.
- A link's frames are read-only to stream interceptors and stats handlers,
  which may read them but not change them:
  - On the dialer, a frame is refused rather than written, which ends the
    link as a failed write does, if an interceptor sent it twice, gave it
    another list of envelopes or appended to its own, made one of its
    envelopes another size or body type, in place or by putting another in
    its slot, or made its body types another size. What it changed in any
    other way is written as it is.
  - On the dialer, an interceptor passes a frame on before its own
    `SendMsg` returns. One it forwards later, from a goroutine of its own,
    is refused, which ends the link, and the frame's messages are lost
    without a dead letter.
  - On the server, what an interceptor changes in a frame through
    reflection is no longer dispatched: the frame's bytes as they arrived
    are.
  - A server codec that fills a frame through reflection, rather than
    unmarshal it through its protobuf methods as gRPC's codec does, ends
    the link. So does gRPC's own codec in a binary built with protobuf-go's
    `protoreflect` tag, which turns those methods off: such a node receives
    nothing from its peers.

  An interceptor that only reads frames, or counts their bytes, and passes
  them on at once needs no change. Metadata belongs in `Hooks.OnSend`, which
  may add to what a message carries.

### Changed

- A message takes fewer bytes on the wire: a 4-byte one to a PID, sent alone
  as at low load, 14 rather than 41 once the link has carried its type, of a
  23-character name, and 14 rather than 16 among others.
- A message to a peer may take all of `Config.MaxMessageSize` but 32 bytes,
  rather than 48, as no incarnation travels with it.
- A link's writer sizes each frame once, not twice, and the reader
  dispatches a frame's bytes whether or not an interceptor read it.
- In proc's own benchmarks (`bench_test.go`), against v0.4.3, on an Apple M3
  Max under macOS and under Linux in a container on it:

  | | macOS | Linux |
  |---|---|---|
  | A remote call | 6.5 → 5.9 µs | 6.5 → 5.8 µs |
  | A stream of remote sends | as long | 216 → 170 ns |
  | A remote stream, 16 messages in flight | 748 → 610 ns | 633 → 515 ns |
  | A remote stream, 256 messages in flight | 306 → 271 ns | 477 → 372 ns |

  A remote call allocates a tenth less, 1.6 KiB. Local calls and sends take
  as long.

## v0.4.3 (2026-12-11)

The wire and the API are unchanged: nodes of v0.4.2 and v0.4.3 share a
cluster. Local calls and calls over TCP are faster, and so are streams
with messages in flight. A stream of local sends is slower. In proc's own
benchmarks (`bench_test.go`), on an Apple M3 Max under macOS and under
Linux in a container on it, against v0.4.2:

| | macOS | Linux |
|---|---|---|
| A local call | 894 → 749 ns | 1,199 → 752 ns |
| A remote call over loopback TCP | 42.9 → 35.1 µs | 24.4 → 8.8 µs |
| A stream of remote sends | 257 → 174 ns | as long |
| A local stream, one message in flight | 605 → 447 ns | 432 → 314 ns |
| A remote stream, 256 messages in flight | 407 → 337 ns | 599 → 492 ns |
| A stream of local sends | 44.8 → 62.7 ns | 46.9 → 66.7 ns |

```sh
go get braid.services/proc@v0.4.3
```

### Changed

- procserver fixes its server's flow-control windows at 1 MiB. With
  gRPC's own, which grow from an estimate of the bandwidth, the server
  pinged the dialer for nearly every message on a quiet link. A link now
  carries at most 1 MiB a round trip: about 10 MiB/s to a peer 100 ms
  away. A program whose peers are that far gives larger windows with
  `WithServerOptions` (`grpc.InitialWindowSize` and
  `grpc.InitialConnWindowSize`), which override procserver's. A program
  that serves the node on a server of its own, with `Node.Register`,
  fixes the same windows, as the examples now do.
- An inbound frame wakes each process it brought messages to once, after
  the whole frame is dispatched, rather than once a message. A frame's
  first message waits for the rest of the frame: up to about half a
  millisecond for the largest a link writes, 16,384 messages. A frame of
  one message, as a call or a send at low load travels, waits for
  nothing. A process whose mailbox is bounded (`WithMailboxLimit`) is
  woken at once, so that it drains while the frame is dispatched
  ([docs/DESIGN.md](docs/DESIGN.md), "A frame wakes each process once").
- A waiting process waits on its mailbox alone, not in a select over its
  mailbox, its inspect requests and its context. A local call makes 2
  allocations rather than 4.
- A stream of local sends is slower because its receiver is now faster.
  It keeps pace with its sender, and the two swap batches of a few
  messages over the mailbox's lock. In v0.4.2 the sender ran ahead, and
  each side worked through large batches on its own. The mailbox barely
  grows with such a stream: under macOS, half a byte a message rather
  than 58 ([docs/DESIGN.md](docs/DESIGN.md), "A stream's speed depends on which
  side is ahead").
- A remote send finds its link with no lock. A link's writer sizes each
  frame exactly, and puts at most 16,384 envelopes in one.

### Fixed

- `Node.Inspect` could return its context's error when the process had
  already answered: a select picked at random between the two. It now
  returns the answer.
- A stream interceptor that appended envelopes to a frame wrote over the
  next ones queued on the link, which were never sent.
- `ReceiveInfo.Waited` was measured on the wall clock, so a step of the
  clock showed in it. It is now measured on the monotonic clock, as
  `MailboxInfo.OldestAge` is.

## v0.4.2 (2026-12-11)

The wire and the API are unchanged: nodes of v0.4.1 and v0.4.2 share a
cluster. Local sends are faster, and senders on one node no longer slow
each other: in [the benchmarks](https://github.com/braid-services/benchmarks)
on an Apple M3 Max, a stream of local sends takes 44 ns a message rather
than 61, and eight senders, each to a process of its own, take 15 ns a
message rather than 128. Remote sends and calls take as long.

```sh
go get braid.services/proc@v0.4.2
```

### Changed

- A delivery finds its process with no lock. Every send and delivery on
  a node took the node's lock shared, a write to one word that all its
  senders made, so eight senders took longer a message than four. A
  process is now found by its PID in a table of slots of the node's own,
  and by its name in a `sync.Map`, both written under the lock as before.
- Taking a queued message makes one atomic write rather than five. A
  process that finds a message queued stays `StateRunning`, rather than
  turning `StateIdle` and back, as `StateIdle`'s doc says, and what its
  sends inherit is cleared only when the last message set it.
- In the benchmarks' stream of local sends, the sender now runs ahead of
  its receiver on the M3 Max, as it did under Linux, and the mailbox
  holds what it ran ahead: 62 bytes a message rather than 1, given back
  as the receiver catches up.

### Added

- A promise named in [docs/INVARIANTS.md](docs/INVARIANTS.md), with a
  guard: a process's name and its PID come and go as one (I46). Once
  `Whereis` finds a process by its name, `Node.Process` finds it by its
  PID, and once its PID no longer finds it, its name does not either. It
  held under the node's lock; the lookups without it keep it.

## v0.4.1 (2026-12-10)

The wire and the API are unchanged: nodes of v0.4.0 and v0.4.1 share a
cluster. A stream of remote sends is faster than in v0.3.2: in
[the benchmarks](https://github.com/braid-services/benchmarks), 263 to 285
ns a message on an Apple M3 Max, rather than 279 to 309, and on Linux, in
a container on the same machine, about 230 rather than 297.

```sh
go get braid.services/proc@v0.4.1
```

### Fixed

- A stream of remote sends had slowed in v0.4.0, to 467 to 499 ns a
  message on the M3 Max and 338 on Linux. A link's writer allocated its
  senders' next buffer while it held the queue's lock, and a send that
  came meanwhile waited for it, parked. v0.4.0's writer, quicker, took
  the queue far more often: on the M3 Max, for frames of about 26
  messages rather than 500. It now allocates the buffer outside the lock,
  after each batch it takes, for the next.

### Changed

- A remote send or call held its envelope to `Config.MaxMessageSize` by
  measuring it with `proto.Size` before queuing it, which took twice as
  long as encoding a small message. It now adds up the lengths of the
  envelope's text, bytes and metadata, with room for the rest, and
  measures one with `proto.Size` only near the limit.

## v0.4.0 (2026-12-10)

The wire changes, and only the wire: the API is as it was, but a node of
v0.4.0 and one of an earlier release refuse each other's links, as their
protocol versions differ (2 and 1). Move a cluster's nodes to v0.4.0 all
at once: stop the cluster and start it again on v0.4.0, or start v0.4.0
nodes as a cluster of their own and move the work to it. A send in a
busy frame takes a quarter of the bytes it did.

```sh
go get braid.services/proc@v0.4.0
```

### Changed

- A frame names each body type once, in `Frame.body_types`, and an
  envelope its type by its place there (`Envelope.body_type_index`),
  rather than by name. Each incarnation goes XORed with that of its end
  of the link, so the node and its processes as each runs now send none.
  A send of a 4-byte message to a PID from a process takes 16 bytes in a
  frame of many rather than 59, and 41 alone; from the node itself, 14
  rather than 57.
- A stream of remote sends in
  [the benchmarks](https://github.com/braid-services/benchmarks), on an
  Apple M3 Max, takes 467 to 499 ns a message rather than 279 to 309, and
  allocates two fifths more bytes. Its writer, quicker now, keeps up with
  its sender, and writes frames of about 26 messages rather than 500, each
  a gRPC message and a wake for the reader. On Linux, in a container on
  the same machine, frames hold thousands of messages either way, and the
  stream takes 338 ns a message rather than 297. A remote call takes as
  long.
- A stream interceptor or a stats handler that reads a frame through
  reflection, while the `RecvMsg` that received it runs, sees it as the
  wire has it: body types by index, and incarnations XORed.
- A message to a peer leaves 48 bytes of `Config.MaxMessageSize`, not 32,
  for what its frame may add.

## v0.3.2 (2026-12-10)

The wire and the API are unchanged: nodes of v0.3.1 and v0.3.2 share a
cluster. A link reads its peer's messages with half the allocations.

```sh
go get braid.services/proc@v0.3.2
```

### Changed

- A link's reader no longer decodes each frame into a `Frame` and an
  `Envelope` a message. It parses the frame's bytes into envelopes, and
  decodes each body from those bytes, with buffers that links share
  through a pool. In [the benchmarks](https://github.com/braid-services/benchmarks)
  on an Apple M3 Max, a stream of remote sends takes about 284 ns a message
  rather than 328, with 3 allocations rather than 6 and 46% fewer bytes; a
  remote call takes as long, with 35 allocations rather than 43 and a
  quarter fewer bytes.
- A stream interceptor or a stats handler on the server sees each frame
  a link receives as a message of the package's own, not a
  `*procv1.Frame`: code that type-asserts `*procv1.Frame` skips those
  frames. Read through protobuf, as `protojson`, `proto.Marshal`,
  `proto.Size` and `proto.Clone` read it, it is the frame;
  `proto.Clone(m.(proto.Message)).(*procv1.Frame)` gives a `Frame` with
  either version. The reader empties it once the `RecvMsg` that received
  it has returned and the frame is dispatched, so one kept longer is a
  copy. A frame that does not decode no longer fails `RecvMsg`: the
  reader refuses it right after, and the link ends with an `Internal`
  status, as gRPC's decoding ended it before.

### Added

- A promise named in [docs/INVARIANTS.md](docs/INVARIANTS.md), with
  guards: a frame is dispatched as `proto.Unmarshal` decodes it, whole or
  not at all (I45). It held, through gRPC's decoding; the link's own
  parser keeps it now, and `FuzzFrame` checks the parser against
  `proto.Unmarshal`.

## v0.3.1 (2026-12-09)

The wire and the API are unchanged: nodes of v0.3.0 and v0.3.1 share a
cluster. Local sends are as fast as in v0.1.0 again.

```sh
go get braid.services/proc@v0.3.1
```

### Added

- A promise named in [docs/INVARIANTS.md](docs/INVARIANTS.md), with a
  guard: of two processes a node spawns, the one whose spawn began once
  the other's had returned has the larger `PID.ID`, whether the node, a
  process or `SpawnMonitor` spawned it (I44). It held already; `PID`'s doc
  now says so.

### Fixed

- A stream of local sends had slowed by about a fifth since v0.1.0, from
  61 to 73 ns a message in [the benchmarks](https://github.com/braid-services/benchmarks)
  on an Apple M3 Max. Since v0.1.1, `Receive` took every message through
  the loop that passes over a `Down` `Demonitor` took back, and fell
  behind its sender. Since v0.2.0, a send built `OnSend`'s `SendInfo`
  with no send hook set, and since v0.3.0 it checked for a nil `Caller`
  through a copy of the sender's origin. `Receive` now takes a message
  already queued in line, and only a `Down` taken back goes through the
  loop; a send with no send hook builds no `SendInfo`, and checks for a
  nil `Caller` in place.

## v0.3.0 (2026-12-09)

Nothing breaks, and the wire is unchanged: nodes of v0.2.1 and v0.3.0
share a cluster. It is a minor release because `Hooks` gains a field,
which its doc reserves for one. A context names its process and its
message, a node alone needs only its name, and `procserver` serves a node
on a gRPC server of its own.

```sh
go get braid.services/proc@v0.3.0
```

### Added

- `Self(ctx)` returns the process whose `Context` ctx is or derives from,
  `Msg.Context` over it included, as a `*Process[proto.Message]`; nil for
  a context of no process, and a nil `*Process`'s send or call fails, as
  a nil `Caller`'s now does, where it panicked.
  `Sender(ctx)` returns the sender of the message of a `Msg.Context`. Code
  handed only a context, an actor's handler say, reaches the process and
  the sender through them.
- `Hooks.OnContext` runs in `Msg.Context`, given the context it made and
  the message's metadata, and returns the context the code handling the
  message is handed: a tracer puts the handling span in it.
- `braid.services/proc/procserver`: `Start(ctx, cfg, lis, opts...)` makes
  a node, serves it on a gRPC server of its own on the listener the program
  opened, starts it, and returns it with the `stop` that stops the node,
  then the server. The server takes the messages `Config.MaxMessageSize`
  lets peers send. `WithServerOptions` and `WithServices` configure it;
  `Plaintext` is the `DialOptions` of links without TLS.

### Changed

- `Config.Resolver` and `Config.Admit` may be left unset by a node alone,
  which then knows no peer, as with an empty `StaticResolver`, and refuses
  every inbound link. A node with peers sets both: `NewNode` refuses one
  with a `Resolver` and no `Admit`, as before, and one with an `Admit` or
  a `Membership` and no `Resolver`, which it used to refuse as it refused
  any node without a `Resolver`. A node alone is
  `proc.NewNode(proc.Config{Name: "a"})`.
- `Msg.Context` allocates once for every message, a context holding the
  sender and the metadata, where it allocated only for a message with
  metadata or a deadline.
- An exiting process answers `Node.Wait` after its other watchers have
  its `Down`: a call to one of them made once `Wait` returns the reason
  comes after it.

## v0.2.1 (2026-12-08)

The wire and the API are unchanged: nodes of v0.2.0 and v0.2.1 share a
cluster. `proctest`'s `Restart` is fixed.

```sh
go get braid.services/proc@v0.2.1
```

### Fixed

- A call on `proctest`'s `Cluster.Conn` right after `Restart` could go on
  the old server's transport, closed but not yet noticed by the client,
  and fail Unavailable. `Restart` now starts the node once the
  connection has seen the old server stop, waiting up to 10s, so the call
  dials the new one. A call made while the node was down still leaves the
  connection in gRPC's backoff after `Restart`; `Conn`'s doc says so, and
  that `grpc.WaitForReady(true)` waits it out.

## v0.2.0 (2026-12-08)

The wire is unchanged: nodes of v0.1.2 and v0.2.0 share a cluster. `Hooks`
is a struct of funcs, so a hook added later breaks no one.

```sh
go get braid.services/proc@v0.2.0
```

### Breaking

- `Hooks` is a struct with a func field per hook, each nil unless set,
  in place of an interface. `NopHooks` and `JoinHooks` are gone.
  `Config.Hooks` is a `[]Hooks`, run in the order listed: metadata passes
  through each `OnSend` and `OnReceive` in turn, and their `Done`s run in
  reverse, as `JoinHooks` did. A node calls only the funcs set. To move,
  set the fields your type implements, and list several taps in place of
  `JoinHooks`:

  ```go
  // before
  Hooks: proc.JoinHooks(tracer, counter)
  // after
  Hooks: []proc.Hooks{{OnSend: tracer.OnSend, OnReceive: tracer.OnReceive}, counter.Hooks()}
  ```

  A field added to `Hooks` in a later minor release breaks no tap that
  names its fields.
- `proctest.WithHooks` takes any number of `Hooks`, installed in order.

## v0.1.2 (2026-12-08)

The wire is unchanged: nodes of v0.1.1 and v0.1.2 share a cluster. What
braid.services/inspect builds on is added; nothing breaks.

```sh
go get braid.services/proc@v0.1.2
```

### Added

- `Node.Stopped`, closed once the first `Stop` has returned, and open
  until then (I40): what serves the node from outside, a stream of its
  events say, ends with it, having had the last event of a `Stop` that
  returned nil.
- A promise named in [docs/INVARIANTS.md](docs/INVARIANTS.md), with a
  guard: `OnSpawn`, `OnExit`, `OnLinkUp`, `OnLinkDown`, `OnMemberUp` and
  `OnMemberDown` each run once the node's snapshots show the change they
  report (I39). It held already; `Hooks`' doc now says so.

### Fixed

- `Node.Inspect` returned the very map the process's `WithInspect`
  function returned, so a caller read it as the process went on changing
  it, a data race that could stop the program. It returns a copy, made on
  the process's goroutine (I41).

## v0.1.1 (2026-12-07)

The wire is unchanged: nodes of v0.1.0 and v0.1.1 share a cluster. Two
behaviours change: `Demonitor`'s, which a process that ignored the `Down`
it left behind does not see, and what a watch that cannot be sent does to
the peer's link, below.

```sh
go get braid.services/proc@v0.1.1
```

### Added

- `WithOnlyMetadata`, a context whose metadata a send or call carries
  alone, merged over nothing the process inherited: for a process that
  forwards what it received earlier, with the metadata it came with.
- Two promises braid.services/pubsub builds on, named in
  [docs/INVARIANTS.md](docs/INVARIANTS.md) with a guard each: a reply
  comes after what its callee sent the caller before it (I35), and a call
  no handler answered fails with the sentinel, never a `*RemoteError`
  (I36).

### Changed

- `Demonitor` takes back a `Down` already in the mailbox: once it returns,
  no `Down` of the monitor is received (I37). A `Down` it takes back still
  counts in `MailboxInfo.Depth` until `Receive` passes over it.

### Fixed

- A `Monitor` or a `Link` of a peer's process that got no link to the
  peer, its dial failing, backed off or overtaken, while the peer's own
  link to this node was up, fired `noconnection` on this node alone: the peer's watches of this
  node's processes never fired, so a process the watcher gave up on went
  on waiting for it. It now cuts the peer's link to this node, and the
  peer sees this node as unreachable too (I38), as for a reply or a `Down`
  that cannot go back.

## v0.1.0 (2026-12-05)

The first release of `braid.services/proc`: Erlang-style processes for Go
over gRPC, with typed mailboxes, and `Send`, `Call`, `Monitor`, `Link` and
`Exit` that work the same whether the target runs in this binary or on
another node.

It is pre-1.0: a minor release may break the API or the wire, and its notes
say how to move. Nodes speak protocol version 1, the service
`braid.proc.v1.Node`.

```sh
go get braid.services/proc@v0.1.0
```

[pkg.go.dev/braid.services/proc](https://pkg.go.dev/braid.services/proc)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Moving from floatdrop/grpcproc v0.17.0

proc is grpcproc's runtime in a module of its own; grpcproc stays frozen at
v0.17.0.

- **Imports.** `github.com/floatdrop/grpcproc` is `braid.services/proc`,
  and its wire's Go package is `braid.services/proc/proto/braid/proc/v1`.
  The test cluster, `grpcproctest`, is `braid.services/proc/proctest`,
  without its in-memory name store (`Names`, `NewNames`,
  `ErrNamesUnreachable`, `Cluster.Names`, `CutNames`, `RestoreNames`): its
  nodes have no `Config.Names`, so a test that sends to a `Global` sets one
  with `proctest.WithConfig`. Actors and supervisors are
  `braid.services/actor`. grpcproc's other packages (pubsub, inspect,
  groups, cron, leader, saga, etcd, otel, the CLI and the protoc plugin)
  are not in this module.
- **No mixed clusters.** The wire is `braid.proc.v1`, its metadata keys
  `braid-*`: a v0.17.0 node that dials a v0.1.0 node finds no service it
  knows and gets `Unimplemented`. Move a cluster at once. The two modules
  register nothing under the same name, so one binary can link both, as a
  bridge between an old cluster and a new one would.
- **Node names.** A node's name is printable ASCII with no space at either
  end, at most 16 KiB, where v0.17.0 took any valid UTF-8: the handshake
  carries it as gRPC metadata, which takes nothing else. `NewNode` refuses
  another name, `Members` leaves out a member reported with one, and a send
  to a peer named so fails without a dial.
- **Starting and stopping.** `Start` after `Stop` began fails with
  `ErrNodeStopped`, even after a `Start` that succeeded, and concurrent
  `Start`s each wait only until their own ctx is done. A `Stop` while the
  first still runs returns at once with an error that matches
  `ErrNodeStopped`, where v0.17.0's returned nil: it cannot say the node
  has stopped. A later one waits, until its own ctx is done, for what the
  first began, and returns nil once that is done.
- **Names.** Errors say `proc: `, and pprof labels are `proc.label`,
  `proc.pid` and `proc.name`. `ProcessInfo` is `Info` and `ProcessState`
  is `State`, as `Node.Process`, `Node.Processes` and the `Hooks` give
  them. `LinkConnecting` is gone: a link is `LinkUp` or `LinkDown`.
- **The incarnation fence never lifts.** Neither `Disconnect` nor a
  `Membership` reporting the newest incarnation gone lets an older
  incarnation of a peer link again: a node refuses one for as long as it
  runs. A node that starts with a lower `Config.Incarnation` (a clock
  stepped back, an instance that started earlier brought back) is refused
  by every peer that saw the newer one, until they restart, so the
  incarnation must grow with each start, as its doc always said.
  docs/DESIGN.md, The fence never lifts, says why: lifting it lost a `Down`.
- **Dialing.** `Config.DialOptions` is `func(peer string)
  []grpc.DialOption`, and `DialOptionsFor` is gone: options the same for
  every peer come from a function that ignores the name. `AdmitTLS` is
  gone: `Config`'s mutual-TLS example checks a peer's certificate
  (`admitByCertificate`).
- **Discovery.** `Registrar`, `Config.Advertise`, `Config.Metadata`,
  `NodeInfo.Advertise`, `NodeInfo.Metadata` and `Member.Addr` are gone:
  `Start` no longer publishes the node, nor `Stop` withdraws it, and links
  dial through `Config.Resolver`. The application publishes where a node
  is, and its metadata, after `Start`, and withdraws it after `Stop`; a
  `Membership` reports names, incarnations and metadata.
  `StaticMembership` is new, a map like `StaticResolver`'s. `Node.Member` is
  gone: `Node.Members` lists them.
- **Sending.** `Node.SendTo`, `Node.CallTo` and `Process.CallTo` are gone:
  `proc.AddrOf[proto.Message](to).Send(ctx, from, m)` and
  `.Call[R](ctx, from, req)` do the same, from a node or a process;
  `Process.SendTo` stays. `Process.SendAfter` and `Timer` are gone:
  `time.AfterFunc` and a send, its timer stopped when the process ends, as
  `SendAfter`'s were. `Config.CopyLocal` is gone: a local send
  passes the pointer, so a sender that changes what it sent clones it
  first. A send, call or exit to a target that names no node fails before
  any hook, `OnSend` included, with an error that names the target, where
  v0.17.0 ran `OnSend` and failed with "empty destination node".
- **Goroutines.** A `Process`'s methods, `Receive` and `ReceiveTimeout`
  aside, may be called from any goroutine; v0.17.0's let another goroutine
  only send, call, ask for an exit, and read the process's PID, `Addr`,
  `Node`, `Context` and `Log`.
- **Watching what a call returns.** `Addr.CallMonitor`, `Addr.CallLink`,
  `Msg.Watch` and `WatchedBy` are gone: call, then monitor or link to the
  PID the answer names; a process that ended in between gives
  `Down{noproc}`.
- **Global names.** The `Global` target stays, resolved through
  `Config.Names`, whose `Names` has one method, `Lookup`. The node no
  longer calls a store's `Watch`, and `Start` waits for nothing of it: the
  application starts its store, and lets it load, before `Start`, or a
  `Global` send finds no holder. Claims are gone (`Process.Claim`, `Claim`,
  `NameClaim`, `NameLister`, `ClaimEvent`, `ClaimEventKind`, `ClaimOption`,
  `ClaimOptions`, `KeepOnLoss`, `WaitForName`, `GlobalName`, `TakenError`,
  `ErrTaken`, `ErrNoNames`, `ReasonNameLost`, `ReasonNameConflict`,
  `Node.Names` and the info's `Globals`): the store that keeps names is the
  application's, and `Node.Wait` tells it when a holder ends.
- **Introspection.** `WithInspect` and `Node.Inspect` stay. `WithQuery`,
  `Node.Query` and `ErrNoQuery` are gone: a registry by PID does it.
  `Node.SetLogLevel` and the info's `LogLevel` are gone: an
  `slog.Handler` keyed by the `pid` attribute does it. `Subscribe`,
  `Event` and `EventKind` are gone: `Hooks` see the same events.
- **Smaller.** `Node.Name` is `ID().Name`, `Node.Peers` the peers of the
  `Info().Links` whose `State` is `LinkUp`, each once, and
  `Node.Membership` the `Membership` the application set. `Msg.Deadline`
  is the deadline of the context `m.Context(context.Background())`
  returns. The `Process.TrapExit` getter, `Export`, `ErrNotLocal`,
  `ReasonKilled` and the info's `Wakeups` are gone; `Export`'s rule is a
  `Policy`, a `func(op Op, name string) bool`. `NewNode` refuses a
  negative `DialTimeout`, `MaxQueued` or `MaxQueuedBytes`: for the two
  bounds, zero is none.

### Fixed since floatdrop/grpcproc v0.17.0

Among v0.17.0's bugs, these are fixed;
[docs/INVARIANTS.md](docs/INVARIANTS.md) gives, for each promise (`I01`,
`I02`, ...), the code that keeps it and the tests that fail when it breaks.

- An admitted peer could answer another peer's call, or fire any monitor
  or link, by its ref: a reply or a `Down` now counts only from the peer it
  answers (I17, I21, I30, I31).
- A second `Reply` to a peer's call could reach the caller first, with the
  wrong answer (I30).
- A process could be found exited while still registered: `Wait` said it
  was gone, and a spawn of its name failed with `ErrNameTaken` (I34).
- `Disconnect`, or a `Membership` reporting a peer's newest incarnation
  gone, lifted the incarnation fence, after which a monitor's `Down` could
  be lost (I09, I21).
- A peer could send a count of ended sessions that made the next one wrap,
  and the two ends then compared their counts the wrong way round (I08).
- A link's writer reused the buffer of a frame gRPC had, so a stats
  handler or tracer that read the frame after `Send` saw the next one (I33).
- A process whose `OnSpawn` hook panicked never ran (I29).
- `Start` left a `Membership` watch it gave up unread, when its ctx ended
  during `Watch`, and read one that a `Stop` begun meanwhile did not wait
  for, so member hooks ran after `Stop` returned (I11, I25).
