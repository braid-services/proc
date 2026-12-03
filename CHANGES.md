# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the wire says whether nodes of the last release and the
new one can share a cluster.

## v0.1.0 (unreleased)

The first release of `braid.services/proc`: the runtime of
floatdrop/grpcproc v0.17.0, moved to a module of its own, cut to what the
core must hold, and checked against a written list of what it promises
([docs/INVARIANTS.md](docs/INVARIANTS.md)). Its nodes cannot share a
cluster with floatdrop/grpcproc's. [docs/DESIGN.md](docs/DESIGN.md) says
why each part is as it is, and what left the core.

```sh
go get braid.services/proc@v0.1.0
```

### Breaking: the module, the package and the names

| floatdrop/grpcproc v0.17.0 | braid.services/proc v0.1.0 |
|---|---|
| `github.com/floatdrop/grpcproc`, package `grpcproc` | `braid.services/proc`, package `proc` |
| `github.com/floatdrop/grpcproc/grpcproctest` | `braid.services/proc/proctest` |
| `github.com/floatdrop/grpcproc/proto/grpcproc/v1` (`grpcprocv1`) | `braid.services/proc/proto/braid/proc/v1` (`procv1`) |
| error texts `grpcproc: …`, `grpcproctest: …` | `proc: …`, `proctest: …` |
| pprof label keys `grpcproc.label`, `grpcproc.pid`, `grpcproc.name` | `proc.label`, `proc.pid`, `proc.name` (`ProfileLabel`, `ProfilePID`, `ProfileName`) |

Errors matched with `errors.Is` against the package's sentinels match as
before; code that compares error texts, or filters profiles by label key,
changes with them.

The extensions are not in this module: `actor`, `pubsub`, `inspect`,
`groups`, `cron`, `leader`, `saga`, `etcd`, `otel`, the CLI and the protoc
plugin each move, after this release, to a repository of its own under
github.com/braid-services, imported as `braid.services/<name>`, and are
ported to it. An extension's types are its core's, so an application that
uses one moves when that extension has moved, and moves it whole.

### Breaking: the wire is a new protocol

- The proto package is `braid.proc.v1` (`proto/braid/proc/v1/proc.proto`),
  the service `braid.proc.v1.Node`, the handshake's metadata keys
  `braid-node`, `braid-incarnation`, `braid-version` and `braid-session`,
  and the protocol version 1, where v0.17.0 spoke 2.
- **Nodes of v0.17.0 and v0.1.0 cannot share a cluster.** Each serves a
  service the other does not know, so a dial either way fails with
  `Unimplemented`, and backs off; no link forms. A cluster moves at once.
  Nothing either module registers uses a name the other does, so the two
  can be linked into one binary, as a bridge between an old cluster and a
  new one would be; their types differ, so such a bridge converts.
- A full mailbox is answered with a status of its own,
  `STATUS_MAILBOX_FULL`, where v0.17.0 sent `STATUS_NOPROC` with the reason
  "mailbox full"; a caller still gets `ErrMailboxFull`. A reply leaves
  `from_id` 0: no node read it.
- An application's proto that embeds `grpcproc.v1.PID` imports
  `braid/proc/v1/proc.proto` and names `braid.proc.v1.PID`; its fields and
  their encoding are as they were.

### Breaking: nothing lifts the incarnation fence

A node remembers, per peer name, the newest incarnation it has seen, and
refuses links from older ones. v0.17.0 forgot it on `Disconnect`, and when
`Membership` reported the newest incarnation gone, so that an older one
could link again. That lost a `Down`: a link held across the lift took back
the count of ended sessions, and a monitor never fired (S1 in PLAN.md;
docs/DESIGN.md, "The fence never lifts"). Now:

- `Disconnect` drops the links, a dial under way and the backoff, and keeps
  the newest incarnation.
- `Membership` reporting the newest incarnation gone drops its links and
  keeps it. An older incarnation reported up is ignored, and `Members` does
  not list it.
- So a node refuses an older incarnation of a peer **for as long as it
  runs**.

What it means: a node that restarts with a lower incarnation than one its
peers have seen (a clock stepped back, an instance brought back that started
earlier, a random or hashed `Config.Incarnation`) is refused by every peer
that saw the newer one, until those peers restart. Its dials fail with
`FailedPrecondition` and back off, the peers' dials to it are refused when
they reach it, and their `Membership` reports of it are ignored. The way
v0.17.0 offered to let an older incarnation back in, `Disconnect`, is gone,
and no other replaces it.

How to move: keep `Config.Incarnation` growing with each start, as its
documentation always said. Left zero it is the start time in Unix
nanoseconds, which grows as long as the hosts' clocks agree to within the
time between two starts; set it only from something that never goes back,
a deploy's generation number say. A node that must come back with a lower
incarnation needs its peers restarted.

A node keeps that state for every peer name it meets, for as long as it
runs: 180 to 275 bytes a name, measured. Where node names change with each
start, a long-lived node keeps more each day its peers are replaced.

### Breaking: removed, and what replaces each

| v0.17.0 | v0.1.0 |
|---|---|
| `Process.Claim`, `Claim`, `ClaimOption`, `ClaimOptions`, `WaitForName`, `KeepOnLoss`, `ClaimEvent`, `ClaimEventKind`, `ClaimLost`, `ClaimRegained`, `ClaimConflict`, `NameClaim`, `NameLister`, `GlobalName`, `TakenError`, `ErrTaken`, `ErrNoNames`, `ReasonNameLost`, `ReasonNameConflict`, `Node.Names`, `ProcessInfo.Globals` | `braid.services/names`: claims tied to their process, and the stores that keep names, etcd's among them |
| `Names`'s `Watch`, `Resolve` and `Claim` | `Config.Names` has one method, `Lookup(name string) (PID, bool)`, which `Global` targets resolve through, and which must not block. `Start` no longer watches the store: one that loads its names in the background loads them before `Start` if sends right after it must find them. `Global`, and `Down.Name` and `Exited.Name` of a watch placed by one, are as they were |
| `proctest`'s `Names`, `NewNames`, `ErrNamesUnreachable`, `Cluster.Names`, `CutNames`, `RestoreNames` | the names extension's test package |
| `Node.Subscribe`, `Event`, `EventKind`, `EventSpawn`, `EventExit`, `EventLinkUp`, `EventLinkDown`, `EventDeadLetter`, `EventMemberUp`, `EventMemberDown` | `Hooks`, which saw every event with the same data: `OnSpawn`, `OnExit`, `OnLinkUp`, `OnLinkDown`, `OnDeadLetter`, `OnMemberUp`, `OnMemberDown`, combined with others by `JoinHooks`; inspect is to build a stream of events on them. To wait for a process to exit, `Node.Wait` |
| `WithQuery`, `Node.Query`, `ErrNoQuery` | a registry of the application's, as inspect is to keep, by PID: the process registers its query function from inside, and it is dropped once `Node.Wait` on the process returns |
| `Node.SetLogLevel`, `ProcessInfo.LogLevel` | an `slog.Handler` that keys on the `pid` attribute of `Process.Log` (as its `WithAttrs` sees it), installed as `Config.Logger`'s handler; inspect is to provide one |
| `Process.SendAfter`, `Timer` | `time.AfterFunc(d, func() { _ = to.Send(ctx, p, m) })`, stopped when the process exits (`defer t.Stop()` in its function); `pprof.SetGoroutineLabels(p.Context())` in the callback keeps the process's labels on it |
| `Config.CopyLocal` | a sender that would mutate a message after a local send clones it first, `proto.Clone(m)` |
| `Registrar`, `Config.Registrar`, `Config.Advertise`, `Config.Metadata`, `NodeInfo.Advertise`, `NodeInfo.Metadata` | the application publishes the node through its discovery extension after `Start` returns, and withdraws it after `Stop` returns; `Member.Addr` and `Member.Metadata` are what the `Membership` reports |
| `Node.Member(name)` | `Node.Members()`, ordered by name |
| `Process.TrapExit()` | the process set it, with `SetTrapExit`; a snapshot has it, `Info.TrapExit` |
| `Export(names...)` | a `Policy` of a few lines, shown in docs/DESIGN.md, "Admission" |
| `ErrNotLocal` | nothing returned it |
| `LinkConnecting` | nothing reported it: a link in `NodeInfo.Links` is `LinkUp`, or `LinkDown` while dials to the peer are backed off. `LinkUp` and `LinkDown` keep their values, 1 and 2; the zero `LinkState` names no state, and prints `LinkState(0)` |
| `ReasonKilled` | proc never produced it; a program that uses the word defines it |
| `ProcessInfo.Wakeups` | `Info.Received`, which it always equalled |

### Breaking: renamed

| v0.17.0 | v0.1.0 |
|---|---|
| `ProcessInfo` | `Info`: in `Node.Process`, `Node.Processes`, `Hooks.OnSpawn` and `Hooks.OnExit` |
| `ProcessState` | `State`; its constants keep their names and values, `StateIdle`, `StateRunning`, `StateWaitingReply`, `StateExiting`, and a value past them prints `State(n)` |

### Added

- `StaticMembership`, beside `StaticResolver`, and the same node-to-address
  map: the member list of a fixed cluster, whose `Watch` reports each of its
  nodes up, in name order, as incarnation 0, and none down, so `Members`
  lists the cluster without a discovery service. It drops no link and
  fences nothing; links still notice a dead peer by themselves.

### Fixed since v0.17.0

- **A lost `Down` after `Disconnect`, or after `Membership` reported a live
  incarnation gone** (S1): the fence, above.
- **A process whose `OnSpawn` hook panicked never ran** (S4). It stayed
  registered and counted, so every later `Stop` ran out its ctx. It now runs
  whatever the hook does, and the panic goes on to `Spawn`'s caller.
- **A peer could make a count of ended sessions wrap** (S5). A count taken
  from a peer was counted on from, so `MaxUint64` wrapped to 0 and the two
  ends compared their counts the wrong way round. A handshake that counts
  more than `MaxUint64/2`, which no node reaches, is now refused at either
  end.
- **A race in `Stop`** (S3): it waited for the releases of global names from
  a goroutine it left behind when its ctx ran out, and a process that
  outlived it and then exited joined that `WaitGroup` from zero, which the
  race detector reports and which can panic. The releases have left with
  the claims.
- **`AdmitTLS` panicked** on an inbound link whose credentials reported a
  verified chain with no certificate in it; such a peer is now refused.
- **A peer that claimed incarnation 0 kept its links** when `Membership`
  reported it gone; it now loses its session, as any other.
- **Member hooks could run after `Stop` returned** (I11). When `Stop` began
  while `Start` was in the `Membership`'s `Watch`, `Start` gave up, but read
  the watch, running member hooks, on a goroutine `Stop` did not wait for.
  `Start` now reads a watch it gives up only to drain it, running no hook,
  until the `Membership` closes it, and returns `ErrNodeStopped`, even if
  its ctx ended too.
- **A `Membership` could block for good** on a watch whose `Watch` call
  outlived `Start`'s ctx: `Start` gave up and never read it. It drains it
  now, as above.
- **A session could end with `io.EOF`** when the peer ended a link's stream
  while this node wrote to it: the writer declared the link lost with the
  `io.EOF` gRPC's `Send` returns on an ended stream, before the reader's
  `Recv` said how it ended. A clean end was reported as `io.EOF`, and an end
  with a status lost the status (in `OnLinkDown`, and in the `LinkError` of
  the calls the session's end failed). The writer now leaves the link's end
  to the reader. It showed as a test that failed about one run in fifteen.
- **`proctest.NewWith` left nodes running** when one of them failed to
  start: the nodes started before it are now stopped when the test ends.

### Changed

- Every `proctest` node runs with hooks: the cluster joins one of its own,
  which `Kill` waits on, after the node's `Hooks`, whatever `WithHooks` or
  `WithConfig` set.
- `NewNode` refuses a negative `Config.DialTimeout`, which made every dial
  fail at once; a configuration error is `NewNode`'s (I19).
