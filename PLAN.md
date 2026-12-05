# Plan: braid.services/proc

The runtime of floatdrop/grpcproc, moved to its own repository as package
`proc`: minimal, documented, and checked against a written list of what it
promises. The source is floatdrop/grpcproc at v0.17.0, which is frozen: no
fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Phases 0 to 4 are done (2026-12-04): bootstrap, import, the safety net
(invariant map, mutation testing, the formal model, `proctest` at 100%,
suspects S1 to S5 fixed), audit and shrink, documentation. What each did
and measured is in this file as of `f6258ff`. CI, the nightly stress and
fuzz jobs, the weekly mutation and model jobs, and the campaign's
workflow are in place. What is
left is Phase 5's campaign and the release. Work that belongs to the core
but not to v0.1.0, the model's gaps included, is `docs/DESIGN.md`'s Open
work.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/proc`, package `proc`, test harness `braid.services/proc/proctest`; the repository is github.com/braid-services/proc, and braid.services serves the import path | Call sites read `proc.PID`, `proc.Down`, `proc.Named[M]`, `proc.WithName`; the constructor stays `proc.NewNode`, since `proc.New` reads as a new process. `https://braid.services/proc?go-get=1`, and the same for every path under it, must answer with `<meta name="go-import" content="braid.services/proc git https://github.com/braid-services/proc">` before anyone outside can fetch the module; the module proxy and pkg.go.dev read the same tag. CI does not need it: it builds the checkout |
| D2 | The repository holds the runtime package, its wire proto and `proctest`, nothing else | actor, pubsub, inspect, groups, cron, leader, saga, etcd, otel, the CLI, the protoc plugin with `options.proto`, examples, benchmarks and the site are not imported |
| D3 | Fresh history: one import commit naming floatdrop/grpcproc@v0.17.0 | The rationale that lived in old commit messages moves into `docs/DESIGN.md` as it is needed, or is read in the old repository |
| D4 | Dependencies: the standard library, gRPC and protobuf | `fsm` is not required: leader and saga, its only users, are not imported |
| D5 | The wire is named for the organization: proto package `braid.proc.v1`, service `braid.proc.v1.Node`, file `proto/braid/proc/v1/proc.proto`, Go package `braid.services/proc/proto/braid/proc/v1` (`procv1`) | Nothing is registered under a name floatdrop/grpcproc uses, so the two modules can be linked into one binary, as a bridge between an old cluster and a new one would be |
| D6 | Verification: an invariant map, mutation testing, a formal model of links and sessions, a long fuzz campaign | `docs/INVARIANTS.md`, `mutation.yml`, `spec/` and `model.yml` are in place; the campaign is Phase 5, run by `campaign.yml` |
| D7 | The first tag is v0.1.0 | The module path is new, so its versions start over; never tag a version not meant to exist, as the proxy keeps it |
| D8 | No wire compatibility with floatdrop/grpcproc: a fresh restart | The wire may change in any way until v0.1.0. A v0.17 node dialling a new one finds no `grpcproc.v1.Node` served and gets `Unimplemented`, so the new protocol counts its versions from 1 again |
| D9 | Names on the wire say `braid`, names seen from Go say `proc` | The proto package and file (D5), metadata keys `braid-*`, the test proto `braid.proc.test.v1`, error prefixes `proc: `, pprof label keys `proc.label`, `.pid`, `.name`. Reasons (`noproc`, `noconnection`, ...) are Erlang's words and stay |
| D10 | Mutation testing in two passes: gremlins v0.7.0 flips operators (arithmetic, comparisons, `++`/`--`, a unary minus); go-mutesting (avito-tech fork, pinned), through `scripts/mutate.sh`, turns a statement into a no-op (an assignment other than `:=`, a call or other expression statement, a `++` or `--`), empties an `if`, `else` or switch `case`, forces an operand of `&&` true or of `||` false, and mutates loops; its arithmetic, number and comparison mutators are off, since gremlins makes those. Neither enters `go.mod` | On one tree they left survivors on 41 and 151 lines, 13 of them shared: each reaches what the other cannot. Neither removes a `defer` or `go` statement, a `:=`, a send, a `return`, or a statement directly in a `select` case, so `defer n.settle(peer)` and every deferred `Unlock` or `cancel` are guarded by tests written for them, not by a mutant. gremlins marks an equivalent mutant on its line, `//nomutant:<type> <reason>`; the script reads `testdata/mutation/equivalent.txt` |
| D11 | The formal model is written in Quint (0.35.0) and checked with its TLC backend | `quint test` replays counterexamples with Node alone; `quint verify --backend tlc` needs Java 17 or later. Apalache took 468 s for 6 steps where TLC covered the whole 3-link space in 107 s, and the random simulator missed a bug TLC finds in seconds, so neither is the checker. TLA+ stays reachable as `quint compile --target tlaplus` |
| D12 | `Disconnect` keeps the fence (S1): it no longer forgets the newest incarnation it has seen | The operator's way to let an older incarnation back in by `Disconnect` is gone (and with D13, every way), and the release notes say so. The model holds all four properties over the whole 3-link space with it |
| D13 | Membership reporting the newest incarnation gone no longer lifts the fence either (S1): nothing does | A node refuses an older incarnation of a peer for as long as it runs, whatever Membership reports, so a node that restarts with a lower incarnation (a clock stepped back, an instance brought back that started earlier) is refused by every peer that saw the newer one until those restart; `Config.Incarnation` must grow, as its doc always said, and the release notes say so. In the model, the two ways of keeping the lift lose a `Down` (12 and 16 steps) through a report that a live incarnation is gone; keeping the fence holds every property over the whole 3-link space |
| D14 | `Config.DialOptions` is one function of the peer's name, `func(peer string) []grpc.DialOption`, nil for none; `DialOptionsFor` is merged into it | One field says how a node dials each peer: options the same for every peer are a function that ignores the name, and a peer's TLS `ServerName` or another installation's credentials need no second field that overrides the first |
| D15 | `AdmitTLS` leaves the API: its check is `Config`'s mutual-TLS example, `ExampleConfig_mutualTLS`, whose `admitByCertificate` the former `AdmitTLS` tests check | The core ships `Admit`, `Policy` and `AdmitAll`, and no certificate scheme: how a credential names a node is the application's, as its TLS credentials are. The example shows the whole wiring, server, dial and `Admit`, in one file |
| D16 | `Node.Name`, `Node.Peers`, `Node.Membership` and `Msg.Deadline` leave the API | Each repeats another: `ID().Name`, the peers of `Info().Links`, the `Config` field the application set, and the deadline of `Msg.Context`'s context over a parent with none. A component that follows the cluster as the node does takes the `Membership` from the application, as the node does |
| D17 | `Node.SendTo`, `Node.CallTo` and `Process.CallTo` leave the API; `Process.SendTo` stays | One way to send to an untyped target: `AddrOf[proto.Message](to).Send(ctx, from, m)` and `.Call[R](ctx, from, req)`, from the node or a process alike. `Process.SendTo` is the ctx-less reply to `m.From` a handler makes, which waits for a dial up to `DialTimeout` |
| D18 | `Member.Addr` leaves the API: a `Membership` reports names, incarnations and metadata | The node never dialed it, only checked and compared it; links dial through `Config.Resolver`. `StaticMembership` stays a `map[string]string`, so one map still configures it and `StaticResolver`, and its `Watch` reads only the keys. A member reported again with the same incarnation and metadata changes neither `Members` nor runs a member hook |
| D19 | Remote spawn-and-watch leaves: `Addr.CallMonitor`, `Addr.CallLink`, `Msg.Watch`, `WatchedBy`, and the wire's `watch = 16` and `watched_id = 17`, reserved | A caller that wants to watch a process a remote call returns calls, then monitors or links to it, and gets `Down{noproc}` if it exited in between; a supervisor on the child's node has no such gap. It cost a field each way on the wire, a watch state on every open call, and two processes' locks at once in spawn. `protoVersion` stays 1 and its hash is replaced (D8). A reply no longer sends `from_incarnation`, which only the watched PID read |
| D20 | `queue[T]` splits into `mailbox` and `linkQueue` | One queue type served two consumers behind a `stamped` flag, sharing only a mutex, a slice, a wake-up channel and close: a process's mailbox pops item by item from a reused buffer and keeps the time stamps and peak; a link's writer drains batches it hands to gRPC, bounded by what it holds until it releases them, and puts back what it did not write. Each type now has only its own methods |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled. None is open.

## Phase 5: campaign and release

The campaign, after the last change to links, sessions or locking before
the tag:
- FuzzScenario, FuzzDispatch and FuzzServeLink for 8 hours each, on a machine
  with many cores, or with `campaign.yml`, started by hand: two jobs of 4
  hours a target, on 4-core runners and within GitHub's 6-hour limit, each
  starting from the corpora both jobs of the last campaign grew, which the
  nightly fuzz job reads so that GitHub keeps them (an input that hangs for
  a minute fails, `HangAfter`); dispatched on main, whose caches those are;
- the stress run 25 times on 1, 2, 4 and 8 CPUs
  (`go test -race -count=25 -cpu=1,2,4,8 -timeout=80m ./...`), which
  `campaign.yml` runs too;
- every failure becomes a seed under `testdata/fuzz` with its fix, and the
  campaign starts again.

`RELEASING.md` says how a release is made: one module, so a tag and its
notes in `CHANGES.md`, and no script. `CHANGES.md`'s v0.1.0 says how to move
from floatdrop/grpcproc v0.17.0, what D8 and D12 to D19 owe the release
notes included.

v0.1.0 is tagged when:
- no question is left open;
- the campaign ran clean after the last change to links, sessions or
  locking;
- the model checks (`spec/run.sh`), and both mutation passes have no
  unexplained survivor;
- every invariant of `docs/INVARIANTS.md` has a guard, and nothing says any
  more that a change before v0.1.0 replaces version 1's hash: I27 in
  `docs/INVARIANTS.md`, `docs/DESIGN.md`'s protocol version, `CLAUDE.md`'s
  rule for the wire and `wireHashes`' doc in `invariants_internal_test.go`;
- braid.services serves the import path (D1): from a clean module outside the
  repository, `GOPROXY=direct go list -m braid.services/proc@main`
  resolves, and `https://braid.services/proc/proctest?go-get=1` answers
  with the same `go-import` meta (`go get` would fall back to the module's
  path). Checked before the tag, since a tag the proxy cannot fetch is one
  nobody can use;
- nothing cites this file, its decisions, suspects or phases, since it is
  deleted at the tag, but `CLAUDE.md`'s paragraph that points to it, which
  the commit that deletes the file deletes too.

## Risks

- **The model drifts from the code.** Its actions are named after the Go
  functions they stand for, and a change to one of those functions changes
  the model in the same pull request; until the replay of its traces
  against real nodes (`docs/DESIGN.md`'s Open work) holds them together in
  CI, review does.
- **An old node meets a new one.** A v0.17 node finds no service it
  knows (D5, D8). After v0.1.0, a change to anything a peer sees bumps
  it again and the release notes say so; before it, the wire changes freely
  and the formal model is updated with it.
- **Lost rationale.** History starts fresh (D3), so a non-obvious line whose
  reason lived in an old commit gets that reason in DESIGN.md or a comment
  when it is touched; the old repository stays readable.
