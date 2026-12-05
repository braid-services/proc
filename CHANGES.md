# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the wire says whether nodes of the last release and the
new one can share a cluster.

## v0.1.0 (unreleased)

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

A node's name is printable ASCII with no space at either end, at most 16
KiB: the handshake carries it as gRPC metadata, which takes nothing else,
so `NewNode` refuses another name, rather than start a node that cannot
dial.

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
  first.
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

- `Disconnect`, or a `Membership` reporting a peer's newest incarnation
  gone, lifted the incarnation fence, after which a monitor's `Down` could
  be lost (I09, I21).
- A peer could send a count of ended sessions that made the next one wrap,
  and the two ends then compared their counts the wrong way round (I08).
- `Node.Stop` raced a goroutine joining one of its WaitGroups (I28).
- A process whose `OnSpawn` hook panicked never ran (I29).
- `Start` left a `Membership` watch it gave up unread, when its ctx ended
  during `Watch`, and read one that a `Stop` begun meanwhile did not wait
  for, so member hooks ran after `Stop` returned (I11, I25).
