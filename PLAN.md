# Plan: braid.services/proc

The runtime of floatdrop/grpcproc, moved to its own repository as package
`proc`: minimal, documented, and checked against a written list of what it
promises. The source is floatdrop/grpcproc at v0.17.0, which is frozen: no
fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

- Phase 0, bootstrap: done 2026-12-02.
- Phase 1, import: done 2026-12-02. `e385ff7` imports v0.17.0 renamed to
  `braid.services/proc`; `43fc06e` renames the wire. CI passes, and the
  stress run (25 times on each of 1, 2, 4 and 8 CPUs, `-race`) passed in
  142 s on 14 cores.
- Phase 2, the safety net: done 2026-12-04. Coverage counts every statement (`2d3b10c`); S1 is
  fixed: nothing lifts the incarnation fence (D12, D13); `proctest` is held
  at 100% (2d); the invariant map is in place, every row guarded (2a).
  2b's allow-list is filled, and both passes are clean on the split
  package, again after the review's fixes and the cuts of D14 and D15
  (2026-12-04): `scripts/mutate.sh`, 1,200 mutants, 855 killed, 41
  allowed in `testdata/mutation/equivalent.txt`, 161 not viable, 143
  timed out (each a hang, such as a dropped `Unlock`); gremlins, 450
  killed, 0 lived, 0 not covered, 56 timed out, 12 skipped as marked
  `//nomutant`. The refresh's survivors got six tests or cases (a node name of
  16 KiB, a call that goes on after `Stop` failed the calls, a link to a
  target that names no node, `Peers` of a one-way link, a link call
  answered with no process beside a link to the zero PID, a Down for a
  watch taken back) and four allow-list entries; one entry took its
  mutant's new key, and two left the list, as tests now kill them. In the
  first pass, nine survivors got tests: a failed spawn's ctx, a settled
  call's watch, a `Wait` answered and a monitor fired each leave nothing
  behind; `Start` ends a failed `Watch`'s ctx, does nothing a second time,
  drains a watch it gave up to its end and leaves `Stop` nothing to wait
  for; and a dial takes a Hello counting `MaxUint64/2` ended sessions. An
  allowed one, `Msg.Watch` without the watched process's lock, has a test
  that `-race` fails in most runs.
- Phase 3, audit and shrink: done 2026-12-04. The removals decided 2026-12-03 are made, a commit
  each, `ce588b6` to `ddfc4c6`: the claims of global names, with S3's
  `n.releases` and its tests (the `Global` target stays, over a one-method
  `Names`); `Subscribe` and `Event`, for `Hooks`; `WithQuery`, `Node.Query`
  and `SetLogLevel`; `SendAfter` and `Timer`; the `Registrar`, with
  `Advertise` and `Metadata`; and `CopyLocal`, `Node.Member`, the
  `Process.TrapExit` getter, `ErrNotLocal`, `LinkConnecting`,
  `ReasonKilled`, `Export` and `ProcessInfo.Wakeups`. Fixed on the way:
  `Start` read a Membership watch that `Stop`, begun meanwhile, did not wait
  for, so member hooks could run after `Stop` returned (I11), and never
  read one whose `Watch` outlived its ctx. Then, a commit each from
  `7421220`: the flake of `TestASessionEndedCleanlyEndsWithNoError/dropped`
  (one run in fifteen), a link's writer that declared its link lost with
  the `io.EOF` gRPC's `Send` gives on a stream that has ended, before the
  reader's `Recv` said how it ended; the wire (`STATUS_MAILBOX_FULL`, no
  `from_id` on a reply, `protoVersion` still 1); `StaticMembership`; the
  renames to `Info` and `State`; stale docs; and the audit's dead code and
  the branches only a helper test reached. Then the code steps, a commit
  each from `c857784`: `node.go`, `link.go` and `process.go` split by
  concern into thirteen files, none over 600 lines, each declaration moved
  whole (`go doc -all` and `go test -list` as before); `Node`'s comment on
  the lock order and what each field under `mu` holds; the tests of the
  twelve `*_mutants` files moved to the files of the behaviour they check,
  their duplicate helpers merged; and `CLAUDE.md`'s file map. The stress
  run passed after them, in 156 s on 14 cores. The API diff from `e385ff7`,
  reviewed as a whole, is the decided set and no more: the removals above,
  the renames, `StaticMembership` added, and `LinkUp` starting at 1. Done
  2026-12-04, with the mutation run on the split package (Phase 2).
- Phase 4, documentation: done 2026-12-04. Its code half is made, a commit each from
  `845596c`: `doc.go`, the package overview (nodes, processes, addresses,
  `Send` and `Call`, monitors, links and exits, global names, I01, I02,
  I15 and I21, what is not guaranteed, which errors are safe to retry);
  the godoc of every exported identifier of `.` and `./proctest` as a
  contract, each claim checked against the code by a review; and
  `example_test.go`'s eight examples, which passed 200 runs of the test
  binary, and 20 under `-race` (`go test -count` runs an example once).
  Then `README.md`, `CHANGES.md` and `docs/DESIGN.md` (`ba177cf`), each
  behaviour claim checked against the code by two reviews, with what they
  found wrong in the code's own docs fixed in `f8c0ca3`; the documents
  stand on their own, naming no predecessor and no other repository
  (`d634ca6`); `docs/INVARIANTS.md` is a section per invariant (`4a0f118`).

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/proc`, package `proc`, test harness `braid.services/proc/proctest`; the repository is github.com/braid-services/proc, and braid.services serves the import path | Call sites read `proc.PID`, `proc.Down`, `proc.Named[M]`, `proc.WithName`; the constructor stays `proc.NewNode`, since `proc.New` reads as a new process. `https://braid.services/proc?go-get=1`, and the same for every path under it, must answer with `<meta name="go-import" content="braid.services/proc git https://github.com/braid-services/proc">` before anyone outside can fetch the module; the module proxy and pkg.go.dev read the same tag. CI does not need it: it builds the checkout |
| D2 | The repository holds the runtime package, its wire proto and `proctest`, nothing else | actor, pubsub, inspect, groups, cron, leader, saga, etcd, otel, the CLI, the protoc plugin with `options.proto`, examples, benchmarks and the site are not imported |
| D3 | Fresh history: one import commit naming floatdrop/grpcproc@v0.17.0 | The rationale that lived in old commit messages moves into `docs/DESIGN.md` as it is needed, or is read in the old repository |
| D4 | Dependencies: the standard library, gRPC and protobuf | `fsm` is not required: leader and saga, its only users, are not imported |
| D5 | The wire is named for the organization (Q3, settled: everything named `grpcproc` follows the rename): proto package `braid.proc.v1`, service `braid.proc.v1.Node`, file `proto/braid/proc/v1/proc.proto`, Go package `braid.services/proc/proto/braid/proc/v1` (`procv1`). The import keeps `grpcproc.v1`, and Phase 1's second commit renames it | Nothing is registered under a name floatdrop/grpcproc uses, so the two modules can be linked into one binary, as a bridge between an old cluster and a new one would be |
| D6 | Verification: an invariant map, mutation testing, a formal model of links and sessions, a long fuzz campaign | Phase 2 and Phase 5 |
| D7 | The first tag is v0.1.0 | The module path is new, so its versions start over; never tag a version not meant to exist, as the proxy keeps it |
| D8 | No wire compatibility with floatdrop/grpcproc: a fresh restart | The wire is audited with the API in Phase 3 and may change in any way until v0.1.0. A v0.17 node dialling a new one finds no `grpcproc.v1.Node` served and gets `Unimplemented`, so the new protocol counts its versions from 1 again |
| D9 | Names on the wire say `braid`, names seen from Go say `proc` | Renamed in Phase 1's second commit: the proto package and file (D5), metadata keys `grpcproc-*` to `braid-*`, the test proto `grpcproc.test.v1` to `braid.proc.test.v1`, error prefixes `grpcproc: ` to `proc: `, pprof label keys `grpcproc.label`, `.pid`, `.name` to `proc.label`, `.pid`, `.name`. Reasons (`noproc`, `noconnection`, ...) are Erlang's words and stay |
| D10 | Mutation testing in two passes (Q2, settled by the Phase 0 trial): gremlins v0.7.0 flips operators (arithmetic, comparisons, `++`/`--`, a unary minus); go-mutesting (avito-tech fork, pinned), through `scripts/mutate.sh`, turns a statement into a no-op (an assignment other than `:=`, a call or other expression statement, a `++` or `--`), empties an `if`, `else` or switch `case`, forces an operand of `&&` true or of `||` false, and mutates loops; its arithmetic, number and comparison mutators are off, since gremlins makes those. Neither enters `go.mod` | On d11cba3's root package they left survivors on 41 and 151 lines, 13 of them shared: each reaches what the other cannot. Neither removes a `defer` or `go` statement, a `:=`, a send, a `return`, or a statement directly in a `select` case, so `defer n.settle(peer)` and every deferred `Unlock` or `cancel` are guarded by tests written for them (2a), not by a mutant. gremlins marks an equivalent mutant on its line, `//nomutant:<type> <reason>`; the script reads `testdata/mutation/equivalent.txt`. See Phase 2b |
| D11 | The formal model is written in Quint (0.35.0) and checked with its TLC backend (Q1, settled by the Phase 0 trial) | `quint test` replays counterexamples with Node alone; `quint verify --backend tlc` needs Java 17 or later. Apalache took 468 s for 6 steps where TLC covered the whole 3-link space in 107 s, and the random simulator missed a bug TLC finds in seconds, so neither is the checker. TLA+ stays reachable as `quint compile --target tlaplus` |
| D12 | `Disconnect` keeps the fence (Q4, settled for S1): it no longer forgets the newest incarnation it has seen | The operator's way to let an older incarnation back in by `Disconnect` is gone (and with D13, every way), and the release notes say so. The model holds all four properties over the whole 3-link space with it |
| D13 | Membership reporting the newest incarnation gone no longer lifts the fence either (Q5, settled for S1): nothing does | A node refuses an older incarnation of a peer for as long as it runs, whatever Membership reports, so a node that restarts with a lower incarnation (a clock stepped back, an instance brought back that started earlier) is refused by every peer that saw the newer one until those restart; `Config.Incarnation` must grow, as its doc always said, and the release notes say so. In the model, the two ways of keeping the lift lose a `Down` (12 and 16 steps) through a report that a live incarnation is gone; keeping the fence holds every property over the whole 3-link space |
| D14 | `Config.DialOptions` is one function of the peer's name, `func(peer string) []grpc.DialOption`, nil for none; `DialOptionsFor` is merged into it (decided 2026-12-04) | One field says how a node dials each peer: options the same for every peer are a function that ignores the name, and a peer's TLS `ServerName` or another installation's credentials need no second field that overrides the first |
| D15 | `AdmitTLS` leaves the API (decided 2026-12-04): its check is `Config`'s mutual-TLS example, `ExampleConfig_mutualTLS`, whose `admitByCertificate` the former `AdmitTLS` tests check | The core ships `Admit`, `Policy` and `AdmitAll`, and no certificate scheme: how a credential names a node is the application's, as its TLS credentials are. The example shows the whole wiring, server, dial and `Admit`, in one file |
| D16 | `Node.Name`, `Node.Peers`, `Node.Membership` and `Msg.Deadline` leave the API (decided 2026-12-04) | Each repeats another: `ID().Name`, the peers of `Info().Links`, the `Config` field the application set, and the deadline of `Msg.Context`'s context over a parent with none. A component that follows the cluster as the node does takes the `Membership` from the application, as the node does |
| D17 | `Node.SendTo`, `Node.CallTo` and `Process.CallTo` leave the API (decided 2026-12-04); `Process.SendTo` stays | One way to send to an untyped target: `AddrOf[proto.Message](to).Send(ctx, from, m)` and `.Call[R](ctx, from, req)`, from the node or a process alike. `Process.SendTo` is the ctx-less reply to `m.From` a handler makes, which waits for a dial up to `DialTimeout` |
| D18 | `Member.Addr` leaves the API (decided 2026-12-04): a `Membership` reports names, incarnations and metadata | The node never dialed it, only checked and compared it; links dial through `Config.Resolver`. `StaticMembership` stays a `map[string]string`, so one map still configures it and `StaticResolver`, and its `Watch` reads only the keys. A member reported again with the same incarnation and metadata changes neither `Members` nor runs a member hook |
| D19 | Remote spawn-and-watch leaves (decided 2026-12-04): `Addr.CallMonitor`, `Addr.CallLink`, `Msg.Watch`, `WatchedBy`, and the wire's `watch = 16` and `watched_id = 17`, reserved | A caller that wants to watch a process a remote call returns calls, then monitors or links to it, and gets `Down{noproc}` if it exited in between; a supervisor on the child's node has no such gap. It cost a field each way on the wire, a watch state on every open call, and two processes' locks at once in spawn. `protoVersion` stays 1 and its hash is replaced (D8). A reply no longer sends `from_incarnation`, which only the watched PID read |
| D20 | `queue[T]` splits into `mailbox` and `linkQueue` (decided 2026-12-04) | One queue type served two consumers behind a `stamped` flag, sharing only a mutex, a slice, a wake-up channel and close: a process's mailbox pops item by item from a reused buffer and keeps the time stamps and peak; a link's writer drains batches it hands to gRPC, bounded by what it holds until it releases them, and puts back what it did not write. Each type now has only its own methods, and the caveats that said which applied to which go |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled. None is open.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository `braid-services/proc`
   (created as `grpcproc/proc`, before the organization was renamed).
2. `go.mod`: `module braid.services/proc`, `go 1.27.1`, no requirements
   until Phase 1 brings code that has them.
3. `LICENSE` (MIT, as the old repository), `.golangci.yml` (golangci-lint v2,
   revive's `unused-receiver` and `unused-parameter`, revive off for tests),
   a `doc.go` with the package clause, a README that points here.
4. `CLAUDE.md`, cut down from the old one to the working rules: modern Go
   through the `use-modern-go` skill, no reimplemented standard library, short
   comments, the gate and a `code-review` pass before every commit, behaviour
   claims checked against the code, D9's naming rule. Nothing about nested
   modules, embedmd, the site or releases of many modules. Its architecture,
   invariants and testing strategy come in Phase 1, with the code they
   describe.
5. Spikes, each a throwaway branch with a short written result:
   - Q1: model the handshake's session count (`epochs`, the `Hello` maximum,
     taking rather than incrementing) in Quint, and check that both ends
     agree. If Quint cannot say it plainly, use TLA+.
     Settled: D11. The model, its runs and TLC's traces are on the branch
     `spike/q1-quint`; it found d6dade0's lost `Down` again with the counts
     taken out, and a lost `Down` in v0.17.0 itself (S1 in Phase 2e).
   - Q2: run each mutation tool over `queue.go` of the imported code. It must
     build generic methods (`Addr.Call[R]`), run `synctest` tests, and finish
     the package in minutes; the suite takes 1.5 s without `-race` on 14 cores.
     Settled: D10. On `queue.go`, gremlins made 37 mutants in 27 s on 14
     workers; go-mutesting 135 in 400 s, serially, exiting 0 whatever lived;
     ooze 96 in 168 s, but only as a library the module would require. Over
     the package, gremlins and go-mutesting through a runner were both run;
     the comparison, the runner and both lists of survivors are on the
     branch `spike/q2-mutation`.

Done when: CI runs gofmt, vet, lint and tests on an empty package, and Q1 and
Q2 are answered.

## Phase 1: import

Two commits. The first, `Import the runtime from floatdrop/grpcproc v0.17.0`,
changes Go names and import paths and nothing else, so it can be checked
mechanically. The second makes the restart visible (D5, D8, D9): the wire's
names, the error prefixes and pprof label keys, `protoVersion = 1`, and the
tests that spell any of them.

What comes over:

| From floatdrop/grpcproc | To |
|---|---|
| root `*.go`, tests and `bench_test.go` included | root, `package proc` and `package proc_test` |
| `grpcproctest/` | `proctest/` |
| `internal/testpb/` | `internal/testpb/` |
| `testdata/fuzz/` (FuzzScenario, FuzzServeLink seeds) | `testdata/fuzz/` |
| `proto/grpcproc/v1/grpcproc.proto` | first the same path, with `go_package = "braid.services/proc/proto/grpcproc/v1;grpcprocv1"`; then `proto/braid/proc/v1/proc.proto`, `package braid.proc.v1`, `go_package = "braid.services/proc/proto/braid/proc/v1;procv1"` (D5) |

With the code come the tooling and documentation it needs:
- `buf.yaml` and `buf.gen.yaml` for `protoc-gen-go` and `protoc-gen-go-grpc`
  only (service `braid.proc.v1.Node`), over `proto` and `internal`;
- in CI, the coverage step (100% for `.`; `./proctest` is measured, 88.1% at
  v0.17.0 with the root package's tests counted, and held to 100% from
  Phase 2d), the generated-code
  job (`buf lint`, `buf generate`, no diff) and the module cache, once there
  is a `go.sum`; `nightly.yml` with the stress run and each fuzzer;
- `CLAUDE.md`'s architecture, invariants and testing strategy, taken from the
  old one and kept to what this repository holds.

What stays behind: `proto/grpcproc/v1/options.proto` (the protoc plugin's,
which no runtime code uses), every subdirectory package, every nested module,
`docs/`, `site/`, `scripts/`, the README's embedded examples.

Renamed in the first commit: the package, import paths, `grpcproctest` to
`proctest`. In the second: what D5 and D9 list, `grpcprocv1` to `procv1` in
the Go code, and `protoVersion`. Not renamed: reasons.

Done when:
- the gate passes: `test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... && go test -race -count=1 ./...`;
- coverage of `.` is 100%;
- `go test -list '.*' .` lists the same 225 tests, fuzzers, examples and
  benchmarks as v0.17.0;
- `go doc -all .` differs from v0.17.0's only in the package name, paths,
  the proto type of `PIDFromProto` and `PID.Proto` (`*procv1.PID`), the
  values of the `Profile*` constants and the text of the error variables;
- the tests of a version mismatch at the handshake pass with the new numbers;
- the fuzz corpus replays and the nightly stress
  (`go test -race -count=25 -cpu=1,2,4,8 ./...`) passes once.

## Phase 2: the safety net

Before anything is cut or moved, make the tests strong enough to notice.
2e comes first; 2a to 2d run side by side.

### 2a. Invariant map

`docs/INVARIANTS.md`: one row per promise, with an ID, the invariant in one
sentence, where the code enforces it, and what fails when it breaks (tests,
FuzzScenario properties, model properties from 2c). The seed list came from
the old CLAUDE.md and DESIGN.md, I01 to I26; the map holds it now.

Procedure, per row: break the invariant on purpose and see what fails. When
nothing does, write the test that does. A test that guards a row says so in
one line, `// Guards I07.`, and `scripts/invariants.sh` fails CI when a row
has no guard. Rows the audit adds or removes in Phase 3 are kept in step.

Done 2026-12-03. The seed rows were checked against the code and reworded
where it had moved: I09 says the fence never lifts (D12, D13); I07 no longer
says that a peer's cancel reaches the handler after all it sent, which
gRPC's server does not promise (its `Recv` may return the cancel with frames
still buffered); I16 and I21 name everything they cover. Six rows were
added: I27 (the wire changes only with `protoVersion`), I28 (S3: when a
goroutine may join a WaitGroup of the node), I29 (S4: a process runs even if
a hook panics), I30 (a call is answered once, with its own answer), I31 (a
link fires as a monitor does) and I32 (member hooks announce each change to
`Members` once). Every row was broken on purpose, 91 edits in all, each run
with `-race` and undone; the map's Breaks section says what each was and
what failed. For 16 of them nothing failed, and for 5 more only a test that
hung for another reason, or one of code that leaves in Phase 3. Twelve of
the 16 and those 5 now have a test that fails, in `invariants_test.go` and
`invariants_internal_test.go`, 13 tests in all: one each for I02, I05, I08,
I16, I17, I19, I23 (whichever of four hooks runs under a lock), I24, I25,
I27 and I31, two for I11. The other four change nothing a test can see
(below). `scripts/invariants.sh` runs in CI after Lint.

Left, as the map's last section says: the four breaks that nothing
observable tells from the code (`supersede`'s `ended` ignoring a restart
changes only the reason a session's end gives; `memberEvent` keeping the
count of an incarnation reported newer leaves both ends counting from the
old count, still agreeing; a link's writer started without `unlabelled`
inherits no labels anyway; the handler selecting on its stream's context
drops only frames gRPC may drop already), which 2b marks as equivalent or
kills; and the lock order beyond hooks (I23): taking two locks the other way
deadlocks only when goroutines interleave, which only the stress run can
show.

### 2b. Mutation baseline

Run both passes (D10) over every non-test file of the root package, with
`-race` off (their cost is per mutant, and the race detector adds nothing a
mutant can kill; a mutant whose only effect is a race lives, and is judged by
hand). Each surviving mutant gets one of three answers:

- a test that kills it;
- the code it mutated is deleted, because no behaviour depends on it;
- it is equivalent (the mutation changes nothing observable): for gremlins,
  marked on its line with `//nomutant:<type> <reason>`; for the script, its
  key and why in `testdata/mutation/equivalent.txt`.

gremlins' size on d11cba3: 542 mutants, 441 killed, 48 lived, 24 timed out
(tests that hang: detected, not counted as kills), 26 not viable (string `+`
turned into `-`), 3 not covered, in 12 min 24 s on 4 workers. Among the 48,
each with no test that fails:

- `n.epochs[peer]++` and `n.settling[peer]++` turned into `--` (I04, I05,
  I08);
- `settle`'s `n.settling[peer] == 0` negated (I05);
- `peer.Incarnation > n.newest[peer.Name]`, where a new incarnation's count
  starts from 0, negated (I08).

FuzzScenario may find these with time to fuzz; `go test` replays only its
seeds, and a weekly job that cannot see them is no gate.

Two things the numbers hide. `go test` exits 1 for a build error as for a
failing test, so a mutant that does not compile counts as killed in
gremlins: the kill rate is inflated, never the survivors. And gremlins never
removes a statement, while a dropped `n.mu.Unlock()`, `close(ch)` or
`n.settling[peer]++` is the change the lock and counter invariants fear
most. So the second pass is go-mutesting, with the mutators D10 lists. As
shipped it runs serially, swaps the real file in place, exits 0 whatever
lives, and keys its allow-list on a hash of the whole file, which any edit
breaks. `scripts/mutate.sh` (about 200 lines of bash, from the trial's
runner on branch `spike/q2-mutation`) runs it instead: it tests a snapshot
of the tree, whose unmutated tests must pass first; tests each mutant in one
of `WORKERS` copies, after building and vetting it, so one that does not
compile is not viable rather than killed; ends each at `TIMEOUT`; and keys
`equivalent.txt` on a hash of the file's name, the changed lines, two lines
around them and what replaces them, with `-n` added to a hash repeated in a
file (two identical blocks in `node.go`), so every key is unique. It exits 1
on a survivor `equivalent.txt` does not list, and 2 when the run cannot be
made.

What neither pass reaches: a `defer` or `go` statement, a `:=`, a send, a
`return`, and a statement directly in a `select` case are never removed. That
includes `defer n.settle(peer)` (I05) and every deferred `Unlock` and
`cancel`; their tests come from the invariant map (2a), which breaks each on
purpose, not from a mutant.

Its size on d11cba3, from a run with every mutator on (49 min on 4 workers),
kept to the mutators D10 lists: 1,328 mutants, 803 killed, 184 lived on 151
lines, 108 timed out, 233 not viable. Some that gremlins cannot make, each
with no test that fails:

- `admit`'s wait for `settling` with `!n.stopped` forced true (link.go:895);
- `supersede`'s `ended` with `!restarted` forced true (link.go:862);
- the late link's session end without its `n.in[peer.Name] != nil`
  (link.go:727);
- removed `l.cancel()`, `scancel()` and `l.close()` calls (link.go:205, 539,
  970; node.go:714).

Done when no mutant of either pass in `link.go`, `node.go`, `process.go`,
`queue.go`, `addr.go`, `admit.go` or `names.go` survives unexplained. Both
are weekly CI jobs (`.github/workflows/mutation.yml`) that fail on a
survivor not marked or listed: gremlins in one job, and go-mutesting in four
(`SHARD=1/4` to `4/4`, each generating every mutant and testing every
fourth, since one job would take hours on a 4-core runner), each uploading
what it found. Locally:

```sh
go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash \
  --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 .
go install github.com/avito-tech/go-mutesting/cmd/go-mutesting@v0.0.0-20261002081621-9ce5f731e321
ALLOW=testdata/mutation/equivalent.txt scripts/mutate.sh . /tmp/mutation
```

`--exclude-files '/'` keeps gremlins to the root package (`proctest` and
`internal/testpb` have a slash in their paths); `--timeout-min` keeps a slow
runner from turning a kill into a timeout. gremlins exits 10 on a survivor,
the script 1.

### 2c. Formal model of links and sessions

`spec/` holds the model, in Quint (D11), and a README that maps each action
to the Go function it stands for (`dial`, `admit`, `finishDial`,
`serveLink`, `supersede`, `outLost`, `inLost`, `takeLinks`, `peerDown`,
`settle`, `callRemote`, `placeWatch`, `deliverDown`). It grew from the
Phase 0 trial's `sessions.qnt` (branch `spike/q1-quint`): two nodes, one link
each way with ends that close apart, `epochs`, `newest`, the dial in flight,
`Disconnect`, Membership reporting the newest gone, restarts and one
monitor's `Down`. To that it adds `settling` (a teardown takes two steps, and
no link goes in either way while one is under way, so `supersede` is no
longer one atomic step), `lastIn` with the session end of a link it refuses
(`errUnread`), `Disconnect` marking a dial under way, calls, and messages.

The state space was the work. Quint's TLC backend takes no `VIEW` or
`SYMMETRY`, so the reduction is in the model: a normal form that forgets what
nothing reads again (links with both ends closed, spent fields, `lastIn` once
nothing is held), the roles fixed by symmetry (only A monitors, calls and
sends), and the monitor, the call and the messages each in an instance of its
own. At two incarnations each and three links, each instance checks
exhaustively in 6 to 10 minutes at 4 workers, 3.2 to 5.3 million distinct
states (the trial's one monitor, without `settling` or `lastIn`, took 4.2
million), and `spec/run.sh` runs every check in 44 minutes. Four links
were not tried. Each property has a witness, a state it must be able to
reach, so that none holds vacuously; the trial's first drafts of two
properties were wrong in ways only witnesses showed.

State: two nodes, each with an incarnation and per peer an outbound and an
inbound link, a dial, `epochs`, `newest`, `lastIn`, `settling`; one pending
call, one watch or two messages; and what is in flight on each link. Faults:
a link breaks, before its `Hello` or after (a partition under it; the next
dial heals it), a dial fails or lands late, a node restarts with a new incarnation, `Disconnect`,
Membership reporting the newest gone, rightly or not.

Properties, invariants of every state: I01 (`InOrder`), I08 (`Agreement`,
`NoStaleOut`), I09 (`Fenced`), I30 (`NoLostCall`), I21 (`NoLostDown`), and
`Consistent`. A lost `Down` or call is a safety property: a state where the
answer can no longer come and nothing is left to end the session.

Done (2026-12-03): every property holds and every witness is reached within
the bounds the README states, and the model finds again both session bugs
FuzzScenario found in the old repository once their fix is taken out, and
S1:

- old d6dade0: without session counts on both ends, a `Down` goes out over a
  link the peer already ended, and a monitor never fires (`noCounts` breaks
  `NoLostDown` in 13 steps);
- old 89c2f72: without `lastIn`, a held inbound link goes in after a newer
  one and dispatches older messages after newer ones (`p0 got n=1 from
  <a.1.0> after n=3`; `noLastIn` breaks `InOrder` in 16 steps, the replay's
  trace);
- S1: `Disconnect` forgetting `newest`, as v0.17.0 did (`forgetNewest`
  breaks `NoLostDown` in 17 steps).

And without the wait for `settling` (`noSettling`), a link goes in while the
old session's teardown is under way, and that teardown's `nodeDown`, which
matches by peer name, drops the watcher a new monitor put there:
`NoLostDown` breaks in 12 steps.

A model that cannot find a bug already known is not checking enough.

Not done:

- I02 to I07 as properties of their own. `settling` and `lastIn` are
  modelled, and `NoLostDown` fails without the one, `InOrder` without the
  other, but what `settling` orders within a mailbox, a session's
  `Down{noconnection}` before what the next session carries, needs mailboxes
  in the model.
- I13 (`routeOrCut`, and the answers `dispatch` queues on a dial), I15, I22;
  Membership reporting a newer incarnation up; a third node; refs reused
  across incarnations.
- Liveness under fairness: a monitor of an ended target fires, a call
  returns, `settling` returns to zero, the two ends' counts become equal
  once the network is quiet.

CI (`.github/workflows/model.yml`): on every push, `spec/run.sh quick`
(`quint typecheck`, and `quint test` over the replays, Node alone); weekly
and on demand, `spec/run.sh`, which also runs TLC on each instance. A witness
is searched for with `--observation`, which succeeds once it is reached; a
variant with a known bug must report a violation, which the script inverts.
The runner needs Java 17 or later and a cache of `~/.quint`.

Stretch, after v0.1.0 if not before: the model's simulator writes ITF traces
and an internal test replays them against two real nodes, so the model and
the code are held to each other by CI rather than by review.

### 2d. The harness

Every test trusts `proctest`, so it is held to what the package is: 100%
coverage, each uncovered function given a test or deleted. At v0.17.0 it was
at 88.1%. `Cluster.DialOptions` and `Cluster.Conn` had no caller in the root
package, but inspect's and grpcprocctl's tests dial a cluster's node through
them, so they stay and get tests of their own.

Done 2026-12-03: every statement of `proctest` runs, counting its own tests
and the package's, and CI fails on one that does not. Its tests found that
`NewWith` left the nodes started before one that failed running; it now
registers its cleanup before the first start.

### 2e. Suspects

Bugs the Phase 0 trials point at, confirmed or cleared before anything else
in Phase 2. One confirmed gets a test that fails, then the fix, chosen with
the model.

**S1: a lost `Down` after `Disconnect`.** Found by the Q1 model in v0.17.0.
The path, checked against v0.17.0's code:

1. An inbound link from A is held in `serveLink`'s wait for `settling` on B,
   its `Hello` sent; staleness was judged before the wait.
2. B calls `Disconnect(A)`: it takes the links, its count goes up, and it
   deletes `newest[A]` (v0.17.0's node.go:932).
3. The held link resumes. `supersede` judges it again, and with `newest[A]`
   gone, `meet` takes A's incarnation for a restart, so B takes A's count as
   it comes: the session `Disconnect` ended is forgotten.
4. B dials A again at that count; A sees no ended session and keeps as its
   outbound link one whose server end B closed.
5. A `Down` for B's new monitor goes out on that link and is lost: the
   monitor never fires (I21).

The two counts agree throughout, on a count that forgot a session. With
`Disconnect` keeping `newest`, every property of the model holds over the
whole state space. But in v0.17.0 forgetting `newest` on `Disconnect` was
deliberate (`stale`'s doc said so), so the fix was a decision, not a revert.

Where it stands (2026-12-02):

- Confirmed in Go, for `Disconnect` and for `memberEvent` reporting the
  newest gone: a link from an incarnation already replaced, held in
  `serveLink` across the lift, goes in as a restart and takes the count
  back (`TestALinkHeldAcrossTheFencesLiftIsRefused`, on the local branch
  `s1-refuse-held`). The lost `Down` at the end of the model's trace needs
  the peer not to have noticed a closed link yet, a window the test does
  not reach.
- Refusing such a held link (refuseHeld), and ending the session its Hello
  named as well (refuseHeldEnd), close that trace and fail others: TLC
  finds NoStaleOut broken in 9 steps and NoLostDown in 12 for both, through
  a `Disconnect` with no link in place. A late link from a dead incarnation
  judged after the lift, and `memberEvent`'s lift with a dial under way,
  lose a `Down` with no refusal involved. The model and every trace are on
  `spike/q1-quint`, `spike/q1/s1`.
- The cause they share: after a lift, any incarnation is judged
  "restarted", and its count is taken as it comes, so the count goes back
  and forgets a session that ended.
- Fixed for `Disconnect` (D12): it keeps the fence. In Go,
  `TestAHeldLinkOfAReplacedIncarnationStaysFenced` holds the link from the
  replaced incarnation refused, and `TestDisconnectKeepsTheFence` an older
  incarnation refused after `Disconnect`; both fail on v0.17.0's
  `Disconnect`.
- Fixed for Membership (D13): reporting the newest gone drops its links and
  keeps the fence. The same test's member case, and
  `TestFenceHoldsWhenTheNewestIsGone`, fail on v0.17.0's `memberEvent`. S1
  is closed; the model's runs are on `spike/q1-quint`, `spike/q1/s1`.

**S3: a race in `Node.Stop`.** Found by 2d's stress run (2026-12-03), fixed.
Stop waited for the releases of global names on a WaitGroup of their own,
from a goroutine it left behind when its ctx ran out; a process that
outlived the Stop and then exited added to that WaitGroup from zero while
the leftover goroutine still waited, which `sync.WaitGroup` forbids (the
race detector reports it; it can panic). Each process now holds a count in
that WaitGroup from its spawn until its `terminate` returns, so a release
never adds from zero, and Stop still waits for the
releases last, after the links have flushed; a claim that completes after
its process exited is released on the caller's goroutine.
`TestNamesOfAProcessThatOutlivedStopAreReleased` checks that such a
process's release goes through, and `TestAProcessHoldsReleasesUntilItExits`
that the count is held while the process runs and let go when it exits; the
race itself only `-race` runs show (the first test hit it in 1 of 100 on the
old code).

**S4: a process whose `OnSpawn` hook panics.** Found by S3's review, fixed.
`spawn` registered the process and counted it in `n.wg` and `n.releases`
before it called the hook, and started its goroutine after: a hook that
panicked left a process that never ran, in `n.procs` and both WaitGroups,
so every later `Stop` ran out its ctx. The goroutine is now started in a
deferred call made before the hooks: it still starts after OnSpawn, and
starts even if a hook panics, the panic going on to Spawn's caller.
`TestAProcessRunsWhenItsSpawnHookPanics` fails on the old `spawn`.

**S5: a count of ended sessions a peer can make wrap.** Found by the review
of 2b's link.go triage (2026-12-03), fixed. `supersede` took a peer's count
as sent, and `takeLinks` and `outLost` then counted one more, so a count of
MaxUint64 wrapped to 0 and the two ends compared their counts the wrong
way. No node counts anywhere near it: a handshake that counts more than
MaxUint64/2, the dialer's in `serveLink` or the `Hello`'s in `handshake`,
is now refused as malformed (I08). `TestASessionCountNoNodeReachesIsRefused`
fails without either check.

**S2: the session code has untested branches.** The survivors in 2b that
touch sessions (from gremlins: `epochs` and `settling` incremented the other
way, `settle`'s zero check, the new-incarnation check; from go-mutesting:
`admit`'s wait ignoring a stopped node, `supersede`'s `ended` ignoring a
restart, the late link's session end) are changes a long run of FuzzScenario
might catch, but no `go test` does. Each gets a deterministic test in
`synctest` first, so that S1's fix and Phase 3's cuts are made against tests
that fail when these break.

## Phase 3: audit and shrink

With the net in place, cut. The rule for what stays in `proc`:

1. peers must agree on it (the wire, the handshake), or
2. it cannot be built outside on the public API, or
3. almost every program needs it.

Anything else leaves the core, with a hook in `proc` if it needs one.

| Area | Identifiers | Question |
|---|---|---|
| Global names | `Names`, `NameClaim`, `NameLister`, `Claim`, `ClaimEvent`, `ClaimEventKind`, `ClaimOption(s)`, `KeepOnLoss`, `WaitForName`, `Global`, `GlobalName`, `TakenError`, `ErrTaken`, `ErrNameTaken`, `ErrNoNames`, `Process.Claim`, `Config.Names`, `Node.Names` | `names.go` is 336 lines and `Target` is sealed, so a name target cannot be defined outside today. Keep it, or open `Target` and move names out with etcd as its backend? |
| Introspection | `WithInspect`, `Node.Inspect`, `WithQuery`, `Node.Query`, `ErrNoQuery`, `Node.SetLogLevel` | Built for the Inspector, which is now an extension. Which of these can only the runtime do? |
| Two taps | `Hooks` (`OnSend`, `OnReceive`, ...) and `Subscribe`/`Event` | Is one enough? otel uses `Hooks`, inspect and actor `Subscribe` |
| Timers | `Timer`, `Process.SendAfter` | Only groups uses it. Does it promise more than `time.AfterFunc` plus a send (a cancelled timer never delivers)? |
| Waiting | `Node.Wait` | Needed in the core, or a process with a monitor? |
| Call metadata | `Metadata`, `WithMetadata`, `MetadataFrom` | pubsub and saga use it. Does it need the wire, or can it ride in the message? |
| The wire | every message and field of `proc.proto`, the `braid-*` metadata keys, the `Hello` | Audited like the API (D8): each field says who reads it, or goes, and an API change above that removes a feature removes its fields. Nothing is kept for an older peer; there is none |
| Knobs | `Config.CopyLocal`, `MaxQueued`, `MaxQueuedBytes`, `MaxMessageSize`, `DialTimeout`, `DialBackoff`, `DialOptionsFor`, `Advertise`, `Incarnation`, `Metadata` | Each keeps a sentence saying who needs it, or goes |
| Names that repeat the package | `ProcessInfo` → `Info`, `ProcessState` → `State`; `ErrNoProc` | Rename while nobody depends on `proc` |
| Per-peer state | `newest`, `epochs` | Kept for every peer name a node meets, for as long as it runs (D13): pruning `newest` would lift the fence. Is the growth acceptable where names change with each start, or does an entry go some other way? |
| Proto in the API | `PIDFromProto` | Stays: extensions' protos embed `braid.proc.v1.PID` |
| Membership | `Member`, `MemberEvent`, `Membership`, `Registrar`, `Node.Member`, `Node.Members` | Stays: the core judges links by it. Add `StaticMembership` beside `StaticResolver`, so the cluster always has a member list |

Decided 2026-12-03, from a read-only audit of every exported identifier,
its users in proc and in the old repository's extensions, and the wire:

| Area | Decision | Why |
|---|---|---|
| Global names | Keep the `Global` target and its resolution (`Down.Name`, `Unlink` by name, no allocation per send); `Config.Names` becomes `interface{ Lookup(name string) (PID, bool) }`. Claims leave the core, with the in-memory store from `proctest` | The target needs `Addr`'s internals; claims can be built on `Wait` and `Exit`, and no code outside the core's tests claims a name. Takes `n.releases` (S3's machinery) with it |
| Introspection | Keep `WithInspect`, `Node.Inspect`. `WithQuery`, `Node.Query`, `ErrNoQuery` leave (a registry by PID can replace them); `SetLogLevel`, `ProcessInfo.LogLevel` leave (an `slog.Handler` keyed by the documented `pid` attribute can replace them) | Inspect runs on the process's goroutine inside `Receive`; the others can be built outside |
| Two taps | Keep `Hooks` (and `SendInfo`, `ReceiveInfo`, `Done`, `JoinHooks`, `NopHooks`); `Subscribe`, `Event`, `EventKind` leave; a stream of events can be built on `Hooks` | Every event is published where the matching hook is called with the same data; `OnSend`/`OnReceive` rewrite metadata, which nothing else can |
| Timers | Remove `SendAfter`, `Timer` | They promise nothing beyond `time.AfterFunc` and a send |
| `Node.Wait`, call metadata | Keep | `Wait` is the extensions' "on exit"; metadata is on the wire |
| Knobs | Remove `CopyLocal`; keep the rest, each with its sentence | A sender can clone |
| Registrar | `Registrar`, `Config.Advertise`, `Config.Metadata`, `NodeInfo.Advertise`/`Metadata` leave for the application and the discovery extensions | proc reads none of them; publishing after `Start` and withdrawing after `Stop` keeps the order |
| Membership | Keep; remove `Node.Member` (only tests used it); add `StaticMembership` beside `StaticResolver` | Links are judged by it |
| Renames | `ProcessInfo` → `Info`, `ProcessState` → `State`; keep `Process`, `ErrNoProc` (Erlang's word) | Names free in proc and proctest |
| Small removals | `ErrNotLocal`, `LinkConnecting` (never produced), `ReasonKilled` (never produced), `Process.TrapExit()` (the getter), `Export` (becomes an example) | No user, or never produced |
| Wire | `STATUS_MAILBOX_FULL` replaces `STATUS_NOPROC` with reason "mailbox full"; a reply no longer sends `from_id`, which nothing reads; `PIDFromProto`/`PID.Proto` stay | D8: no older peer to keep them for |
| Per-peer state | Accepted for v0.1.0; `Config.Incarnation`'s doc gets the measured cost (180 to 275 bytes a name). Forgetting a quiet name is an open question for later, checked by the model first, since it lifts part of the fence D13 keeps | |

Then the code itself, each step behaviour-preserving and checked by Phase 2's
net:

- split `node.go` (1,736 lines), `process.go` (1,455) and `link.go` (1,068) by
  concern, for example dispatch, calls and watches, sessions, mailbox, spawn;
- one comment on `Node` that states the lock order and what each field
  under `n.mu` means (`epochs`, `newest`, `lastIn`, `settling`, `announcing`,
  `waiters`);
- delete what coverage and mutation testing showed nothing depends on;
- the tests: grouped by behaviour, helpers in one place, names that say
  what they check.

A bug found here is fixed in `proc` with a test; the old repository is not
touched.

Done when every row above has a decision, the API diff from Phase 1 is
reviewed as a whole (`go doc -all .` before and after), and the Phase 1 gate,
coverage, invariant check and mutation run all pass.

## Phase 4: documentation

- `doc.go`: the package overview godoc shows first: nodes, processes,
  addresses, `Send` and `Call`, monitors and links, what is guaranteed
  (I01, I02, I15, I21) and what is not, which errors are safe to retry.
- Every exported identifier's godoc states its contract: what it does, when
  it fails and with which error, whether it blocks, whether it is safe from
  any goroutine.
- `example_test.go`: runnable examples whose output `go test` checks:
  `ExampleNewNode`, `ExampleNode_Spawn`, `ExampleAddr_Send`,
  `ExampleAddr_Call`, `ExampleProcess_Monitor`, `ExampleProcess_Link`,
  `Example_twoNodes`, `Example_nodeDown`. They replace the README's
  embedded examples. An example has no `testing.T`, which `synctest.Test`
  and `proctest.New` take, so they run real nodes, each behind a gRPC
  server of its own, linked over in-memory connections (bufconn) by a
  helper in the file; `ExampleNewNode` builds its node inline, and serves
  it on a loopback listener, as `TestDialTimeoutBoundsTheDial` listens.
  Each step waits on a call's answer, a channel or a `Down`, never on
  time, so the output is the same on every run.
- `README.md`: what it is, `go get`, one example of under 40 lines, links
  to godoc, `docs/DESIGN.md` and `docs/INVARIANTS.md`.
- `docs/DESIGN.md`: the old document's core sections (Principles, Identity,
  Typed processes, Wire protocol, Links, Admission, Discovery interfaces,
  `proctest`, Process snapshot, Self-inspection, Hooks, Profiles,
  Global names if they stay), rewritten as the model of this package; what
  was rejected; open work that belongs to the core.
- Code comments keep the old rule: short, stating what the code does or the
  invariant it carries, citing the invariant's ID where it helps.

Done when `go doc` of every exported identifier reads as a contract, each
example passes, and a `code-review` pass over the documents checks every
behaviour claim against the code.

## Phase 5: campaign, CI, release

CI (`.github/workflows/ci.yml`): gofmt, vet, golangci-lint, `go test -race`,
coverage 100% for `.` and `./proctest`, `buf lint` and `buf generate` with no
diff, `scripts/invariants.sh`.

Nightly (`nightly.yml`): each fuzzer for 15 minutes, the stress run
(`-race -count=25 -cpu=1,2,4,8`). Weekly: the mutation run, the model check.

The campaign, after the last change to links, sessions or locking before
the tag:
- FuzzScenario, FuzzDispatch and FuzzServeLink for 8 hours each, on a machine
  with many cores, or a manual workflow sharded into 6-hour jobs (the GitHub
  Actions limit);
- the stress run 25 times on 1, 2, 4 and 8 CPUs;
- every failure becomes a seed under `testdata/fuzz` with its fix, and the
  campaign starts again.

`RELEASING.md`: one module, so a tag and release notes that say what broke
and how to move. No release script.

v0.1.0 is tagged when:
- Phases 0 to 4 are done and no question is left open;
- the campaign ran clean after the last change to link or session code;
- the model checks, and the mutation run has no unexplained survivor;
- every invariant of `docs/INVARIANTS.md` has a guard, and I27, `CLAUDE.md`'s
  rule for the wire and `wireHashes`' doc no longer say that a change before
  v0.1.0 replaces version 1's hash;
- braid.services serves the import path (D1): from a clean module outside the
  repository, `GOPROXY=direct go list -m braid.services/proc@main` and the
  same for `braid.services/proc/proctest` resolve. Checked before the tag,
  since a tag the proxy cannot fetch is one nobody can use.

## Risks

- **The model drifts from the code.** Its actions are named after the Go
  functions they stand for, and a change to one of those functions changes
  the model in the same pull request; until the ITF replay (2c's stretch)
  holds them together in CI, review does.
- **An old node meets a new one.** A v0.17 node finds no service it
  knows (D5, D8). After v0.1.0, a change to anything a peer sees bumps
  it again and the release notes say so; before it, the wire changes freely
  and the formal model is updated with it.
- **Lost rationale.** History starts fresh (D3), so a non-obvious line whose
  reason lived in an old commit gets that reason in DESIGN.md or a comment
  when it is touched; the old repository stays readable.
