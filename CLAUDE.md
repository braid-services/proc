# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/proc` gives goroutines Erlang-style processes over gRPC:
typed mailboxes, `Send`, `Call`, `Monitor`, `Link` and `Exit`, the same
whether the target runs in this binary or on another node. It is the runtime
of the github.com/braid-services organization, whose modules are served at
braid.services, and nothing more: actors and supervisors, pub/sub, the
Inspector, groups, cron, leader election, sagas, discovery and telemetry
adapters, the CLI and the protoc plugin are not in it.

The package: `node.go` (`Config`, `Node` and its lock order, its `phase`
and the `teardown` channels Stop waits on, `NewNode`,
`Start`, `Stop`, `Stopped`, `Disconnect`, `Dial`, the registry, the
node's `Exit`), `membership.go` (`Resolver`, `Membership` and their
static forms, `Members`, `recordMember`, `memberEvent` and its
`judgeMember`), `link.go`
(`protoVersion` and the handshake's metadata keys, `outLink` and its writer,
`inLink` and `serveLink`, which reads it: `dialerOf`, `helloSession`,
`installIn`, `putIn`, `readFrames`), `dial.go` (`getOut`, `dialFor`, the
backoff, `finishDial` with `overtook` and `putOut`, `dial`, `handshake`), `session.go` (`peerState`,
the per-peer record under `n.mu`, with `record`, `known` and `prune`; `stale`,
`meet`, `supersede`, `admitOut` and `admitIn`, `outLost`, `inLost`, `takeLinks`, `settle`, `nodeDown`,
`linkUp`, `linkDown`), `send.go` (`send`, `exit`, `route`, `routeOrCut`),
`dispatch.go` (`deliver`, `dispatch` and the `dispatchSend`,
`dispatchCall`, `dispatchReply` it hands envelopes to), `call.go` (calls both ways: a pending
call, an open call, a made call, which its caller's snapshot shows, `reply`,
`replyEnv`), `watch.go` (monitors and links,
their `Down`s and exit signals, `Wait`), `wire.go` (an envelope's
limits and encoding, the text that travels: `wireName`, `wireText`, `encode`,
`fits`, `frameCodec`, the dialer's codec of a link's stream, and
`frameEncoder`, which writes its frames), `frame.go`
(`frameIn`, what an inbound link's reader receives a frame into, and the
parser of its envelopes),
`process.go` (`Process`, spawn options, `Spawn`, `spawn` with `newProc` and
`admitChild`, `run`, `terminate`),
`mailbox.go` (`Msg`, `Receive`, `receive`, the busy clock), `addr.go`
(`Addr[M]`, typed `Send` and `Call`, `Caller`, metadata), `pid.go` (`PID`, `NodeID`,
`Name`, `Ref`, `Down`, the error types), `doc.go` (the package doc),
`queue.go` (`mailbox`, a process's queue, `wakes`, the signals an
inbound frame owes, and `linkQueue`, an outbound link's), `admit.go` (`Policy`, `AdmitAll`),
`names.go` (global names), `hooks.go`, `info.go` (the inspection types and
the snapshots that fill them, the pprof label keys). Tests are grouped by
behaviour, in files named for it (`invariants_test.go` by invariant), with
the helpers most tests share in `helpers_test.go` and
`helpers_internal_test.go`, and a helper of one behaviour beside its tests.
`example_test.go` holds the godoc examples but one: mutual TLS is alone in
`example_tls_test.go`, so that godoc shows the whole file, and its
`admitByCertificate` is what `admit_cert_test.go` tests. `proctest` runs
clusters over bufconn; `procserver` serves a node on a gRPC server of its
own, around a listener the program opened; `internal/testpb` holds the
tests' messages;
`proto/braid/proc/v1` is the wire, `proc.proto`, and `pid.proto`, the `PID`
an application puts in its own messages.

## Working rules

- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, gRPC and protobuf.** Anything that
  needs another belongs in another repository, plugged into an interface
  this one defines.
- **Names on the wire say `braid`, names seen from Go say `proc`:**
  the proto package `braid.proc.v1` and the `braid-*` metadata keys; error
  prefixes `proc: ` and pprof label keys `proc.*`.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either. The release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go test -race -count=1 -run '^TestLinkAcrossNodes$' . # one test
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
buf lint && buf generate                             # after editing a .proto
go test -run '^$' -fuzz '^FuzzScenario$' -fuzztime 5m .        # FuzzDispatch, FuzzServeLink, FuzzFrame too
go test -race -count=25 -cpu=1,2,4,8 -timeout=80m ./...  # the nightly stress, for a concurrency change
(c=$(mktemp -d) && trap 'rm -rf "$c"' EXIT && GOCACHE=$c go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 .)  # mutation: operators flipped, in a throwaway GOCACHE
ALLOW=testdata/mutation/equivalent.txt scripts/mutate.sh . /tmp/mutation  # mutation: statements and branches removed (go-mutesting, see the script)
scripts/invariants.sh                                # every invariant of docs/INVARIANTS.md has a guard
scripts/bench.sh OLD NEW [REGEXP]                    # benchmarks of two revisions, in turn, on the host and in Linux
```

`buf generate` needs `protoc-gen-go` v1.36.12 and `protoc-gen-go-grpc` v1.6.2,
the versions CI regenerates with.

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

Then coverage, which must stay at 100% for `.`, for `./proctest`, whose
count includes the package's tests as well as its own, and for
`./procserver`. Each check lists the
statements no test runs, and prints nothing when there are none:
`go tool cover`'s total is rounded, and prints 100.0% with one statement in
two thousand missed.

```sh
go test -count=1 -coverprofile=coverage.out -coverpkg=. . >/dev/null \
  && awk 'NR > 1 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
go test -count=1 -coverprofile=coverage.out -coverpkg=./proctest ./proctest . >/dev/null \
  && awk 'NR > 1 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
go test -count=1 -coverprofile=coverage.out -coverpkg=./procserver ./procserver >/dev/null \
  && awk 'NR > 1 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
```

## Architecture

The pieces below only make sense together; the long form of each is in
`docs/DESIGN.md`.

**One link per direction, and the inbound one ending is the node-down
signal.** A node sends to a peer over the client stream it opened
(`outLink`) and receives over the one the peer opened (`inLink`), so two
nodes never race to dial one bidirectional stream. Everything between them —
messages, calls, replies, `Down`s — rides those links in order, which is
what gives "a process's last message arrives before its `Down`". An
outbound failure alone only drops that link (`outLost`); the peer is
declared down once its inbound link has ended, everything it sent then
dispatched, or when there is none (`inLost`, `peerDown`). A per-link lock
held while dispatching and while closing means nothing from a closed link
is dispatched after its `Down{noconnection}`.

**Sessions are counted on both ends.** `peerState.epochs` counts, per peer, the
sessions with it that ended. The dialer sends its count in metadata
(`braid-session`); the server answers in its `Hello` with the larger of
its own and the dialer's, its own taken as 0 for an incarnation it has not
met before. A node hearing a larger count than its own ends the session it
thought was current and *takes* the count, without counting one more, so
the two agree, and a restarted peer's count is taken whatever it is. The
`Hello` is never smaller than what the dialer sent, so a dialer that finds
it smaller than its count *now* dialed in a session it ended during the
dial, and drops the link without backing off (`finishDial`). The count does
not order two links of one session, so the server numbers its inbound links
as their `Hello`s go out and refuses one that would go in after a link
numbered later from the same incarnation did (`lastIn`): the peer gave it
up before dialing that one, and its messages would arrive after newer ones.
Unread, they end the session if it is still the one its `Hello` named, as
a link that broke would, or the peer's calls on it might wait for good.

**Incarnations fence links.** A node remembers per peer name the newest
incarnation it has seen (`newest`, `meet`) and refuses an older one; a newer
one's links replace the older one's. Nothing lifts the fence: not
`Disconnect`, not `Membership` reporting the newest gone, so a node refuses
an older incarnation for as long as it runs. The default incarnation is the
start time, made strictly increasing, which also keeps it fresh inside a
`synctest` bubble whose clock stands still.

**`settling` orders a peer's sessions.** A change to a peer's links decided
under `n.mu` is counted in `settling` until it is carried out: a teardown
(`takeLinks`, and `outLost` when no inbound link is left) until the peer is
declared down, a new inbound link until it is announced. An outbound link
dropped, by either, is counted in `closing` until it is closed and its
writer quiet (`closed`, `quiet`), which only `Stop` waits for. A new link either
way waits on `settled` until none is under way — an inbound one in
`admitIn`, a dialed one in `admitOut` — so nothing the new session carries overtakes the old
session's `Down`s, and the old session's end fails nothing that went on the
new one. Every `settling++` of a peer has its `settle(peer)`, or the peer's next
link waits for ever.

**A call or a watch of a peer's process is recorded once its link is
known.** `callRemote` puts the call in `pending`, and `placeWatch` records
the monitor or link, only after `getOut` returned the link they go on; a
session that ends while they wait for a dial is not theirs, and its
`nodeDown`, which matches by peer name, must not reach them. For the same
reason `getOut` dials once more when the dial it joined made a link of a
session that ended meanwhile (`errSessionEnded`).

**Link events are per session.** `linkUp` runs when the first link with a
peer goes in, either way (`began`), `linkDown` when the peer is declared
down. `announcing` counts the link-ups decided and not yet announced, and
`linkDown` waits for it, so a session's end is never announced before its
start; `Stop` waits for it too, for `settling` and `closing`, and for the
writers of the links it closed, so no hook runs on the node's goroutines
once it returns, a `Disconnect` under way included. The first `Stop` does
that work, closing the links included, on a goroutine of its own
(`tearDown`), and every `Stop` waits for the same channels until its own
ctx is done, so one cut short returns at once, the node stopped
(`taken`), even while a hook holds a link, and leaves nothing waiting. A
`Stop` while the first runs returns `ErrNodeStopped` at once; a later one
waits for what the first left; no process or hook may call `Stop`. `Stop`
announces no session's end. Member hooks (`memberChanged`) run on the goroutine reading the `Membership`, after
`recordMember` changed `Members` and the member's links were judged
(`memberEvent`); an event that changed nothing announces nothing. `Stop`
waits for that goroutine to end (`watched`), which the `Membership` does
once its ctx is, so no member hook runs after a `Stop` that returned nil
either; one that ctx cut short promises no such thing, for any hook. A
watch `Start` gave up, which `Stop` does not wait for, is drained with no
hook run.

**`Wait` is a watch without a process.** It puts a watcher whose PID is the
node's own (ID 0) on a process of this node, and `deliverDown` answers the
waiter (`waiters`, under the leaf `waitersMu`) instead of looking a process
up. It is local only: a `Down` to the node's PID over a link would have no
process to carry it.

**Lock order.** An inbound link's `mu` is outermost: it is held while a frame
is dispatched and while the link closes, and dispatch takes `n.mu`, process
locks and `n.pendingMu` under it, so nothing holding those may take it.
`n.mu` (an `RWMutex`: sends over a live link find it in `outs`, and
deliveries their process in `procs` and `names`, all read without it) comes
before a process's `mu`, never inside it, and no two processes' locks
are held at once. `n.pendingMu` is a leaf:
nothing is locked while it is held. `n.mu` is let go before links are closed
or a peer declared down (`supersede` unlocks around `linksLost`), so no hook
or user code runs under it.

**Dispatch never waits for a dial.** The goroutine reading a link dispatches
each frame itself; answers it makes (no such process, wrong type) to a peer
it has no link to yet are queued on the dial and written first once it is
up.

**An answer that cannot go back cuts the link its request came by.** A
peer's call carries `via`, the inbound link it arrived on, into its open
call (`answerTo.via`), and a watch into the watched process's `watchers`;
`routeOrCut` aborts that link, never the peer's current `in`, which may belong to a
newer session that is owed nothing. A watch that gets no link to the peer
cuts the peer's `in` current then (`placeWatch`, I38), the session it would
have gone on, so the peer's watches fire as the watcher's does. The inbound
handler never selects on the stream's context: it reads until `RecvMsg` fails.
A half-closed stream, as `Stop` leaves, ends with EOF after every frame; a cancelled one may lose
frames gRPC had already buffered (its read picks at random between the two).

**Types live on the address.** `Addr[M]` carries the message type, so every
send is checked by the compiler; the untyped process is
`Process[proto.Message]`, one implementation. Types do not cross the wire:
the receiving node checks `decoded.(M)`, and a mismatch is a dead letter
with reason `type`, never a panic in the process. Local sends pass the
pointer: a sender that changes what it sent clones it first.

**Delivery is at-most-once, and errors say what is safe.** A failed dial
backs off (`DialBackoff`, a half-open breaker: one send redials while the
rest fail at once), and a link that ends within `DialTimeout` of coming up
counts as a failed dial. Only a `LinkError` whose `Unsent` is set is known
safe to send again; a call that ends with its context, or is waiting when its
node stops, may have been handled. Replies and `Down`s are never refused by
`MaxQueued`, and one that cannot be routed cuts the peer's link, or its
monitor would never fire. A mailbox bounded by `WithMailboxLimit` refuses a
message as a dead letter and a call with `ErrMailboxFull` (sent as
`STATUS_MAILBOX_FULL`), never a `Down` or an `Exited`.

**Admission is one decision per link.** A node with no `Config.Admit`
refuses every link, since a peer is whoever its metadata says: `AdmitAll`
trusts the network, and any other check is the application's, as its credentials are (the mutual-TLS
example's `admitByCertificate` is the reference). It refuses a link,
which the peer sees as `PermissionDenied`, or returns the `Policy` that
judges the sends, calls, monitors (a link travels as one) and exits on it, by
process name. What a `Policy` refuses is answered as for a process that does
not exist: `ErrNoProc`, `Down{noproc}`, or dropped. Answers (replies,
`Down`s, demonitors) are never judged, but count only from the peer they
answer: a reply only for a call that went to it (`deliverReply`), a `Down`
only for a watch of its process (`dropWatch`).

## Invariants that are easy to break

[`docs/INVARIANTS.md`](docs/INVARIANTS.md) lists what the package promises,
a section each (`I01`, `I02`, ...): the code that keeps it, and the tests
that failed when it was broken on purpose. Each such test says so above its
func, `// Guards I07.`, as a property of `spec/` does above it, and
`scripts/invariants.sh` fails CI when an invariant has none, two sections
share an ID, or its section's **Guards** or **Model** item and the marked
tests or properties differ: a new promise comes with its section and a test
that fails without it. The rules most easily broken:

- A change to the wire, the handshake's metadata or what a peer may send
  bumps `protoVersion` in `link.go` and records the new wire's hash in
  `wireHashes` (I27), and the release notes say whether nodes of the last
  release and this one can share a cluster.
- No user code or hook runs under `n.mu` or a process's `mu`
  (I23); every `settling++` of a peer has its `settle(peer)` (I05).
- A peer is declared down from its inbound link, never from an outbound
  failure (I07); `epochs` is taken, not incremented, on a larger count, and
  nothing forgets `newest` (I08, I09).
- A goroutine the package starts is `unlabelled`, unless it is a process
  (I24). A goroutine that `Stop` counts in a WaitGroup (a process, a dial)
  joins it only before `Stop` waits on it or while it counts above zero
  (I28); a link's goroutines are not counted, and end with their stream
  (I25).

## Testing strategy

- **Deterministic time is `testing/synctest`, not a clock interface.** Nodes
  and `proctest` clusters run inside a bubble as they are: processes wait on
  channels the bubble sees, bufconn connections are channels, and timers keep
  the fake clock. A test that needs time to pass sleeps inside the bubble;
  one that waits for quiet calls `synctest.Wait`.
- **`proctest` is the cluster.** `New(t, "a", "b", "c")`, `Partition`,
  `Heal`, `Kill`, `Restart`: a node dying is a plain `go test`. Its nodes
  redial at once (`DialBackoff` negative), so a send right after `Heal`
  reaches the peer.
- **Examples run outside a bubble.** An example has no `testing.T`, which
  `synctest.Test` and `proctest.New` take, so `example_test.go` runs real
  nodes linked over bufconn (`startNodes`), and each step waits on a call's
  answer, a channel or a `Down`, never on time. `go test -count` runs an
  example once: to repeat them, run the test binary in a loop
  (`go test -c`, then `-test.run '^Example'`).
- **Black-box first.** Most tests are `package proc_test` against the public
  API; `*_internal_test.go` files reach internals only for what the API
  cannot set up (sessions, dispatch, backoff).
- **The fuzzers check promises, not outputs.** `FuzzScenario` reads bytes as
  operations on a three-node cluster — spawns, sends, calls, monitors, links,
  exits, partitions, kills, restarts — and checks what the package promises
  of any run: per-sender order, at most once, never to a restarted node's
  process, a call gets its own answer or an error, a monitor fires at most
  once and exactly once for a target that ended, nothing is left running. Its
  settle loop waits until a minute passes with nothing new, since processes
  calling themselves keep the cluster busy. `FuzzDispatch` and
  `FuzzServeLink` feed a node arbitrary frames; `FuzzFrame` checks the
  link's parser of a frame against `proto.Unmarshal`, and the
  dialer's `frameEncoder` against both. CI replays the corpus; the
  nightly job fuzzes each target for 15 minutes and prints a failing input,
  which goes under `testdata/fuzz` as a seed. Before a release,
  `campaign.yml`, started by hand, fuzzes each for hours in two jobs and
  runs the stress beside them. An input that runs for a minute of real time
  panics (`HangAfter`), its goroutines' stacks written to
  `$PROC_HANGS/hang-<pid>.txt` (the temp directory if unset), as the fuzzer
  has no timeout and goroutines waiting on a mutex are no deadlock to
  synctest.
- **Speed is judged on calls, windows, fan-in, pairs and latency under
  Linux, not on floods** (DESIGN, "How speed is judged"): a flood is a
  guard, which may not grow more than a tenth slower, nor allocate more.
- **Flakes are measured, not guessed.** The nightly job runs the suite 25
  times on 1, 2, 4 and 8 CPUs under `-race`: flakes have shown up in about 2%
  of race runs. Run that locally for any change to links, sessions or
  locking.
- **Coverage is at 100% and CI fails below it** for `.`, `./proctest` and
  `./procserver`. A new branch with no test is a branch nobody has read.
- **Mutation testing checks that a test fails when the code changes**, which
  coverage cannot: a line that runs but whose effect nothing checks, such as
  a dropped `n.mu.Unlock()`, `close(ch)` or `p.settling++`. Weekly
  (`mutation.yml`), over the package: gremlins flips arithmetic (`+` and
  `-`, `*` and `/`, `%` to `*`), comparisons (`<` to `<=` or `>=`, `==` to
  `!=`, ...) and `++`/`--`, and drops a unary minus; `scripts/mutate.sh` runs
  go-mutesting's mutants that turn into a no-op an assignment (not a `:=`), a
  call or other expression statement, or a `++` or `--`, empty the body of an
  `if`, `else` or switch `case`, replace an operand of `&&` with `true` or of
  `||` with `false`, falsify a `for` loop's comparison, swap `break` and
  `continue`, or put a `break` first in a range loop. Neither pass removes a
  `defer` or `go` statement (so not `defer n.settle(peer)`, nor a deferred
  `Unlock` or `cancel`), a `:=`, a send or a `return`, or a statement directly
  in a `select` case: what they do needs a test written on purpose. Each job
  fails on a mutant that lives unmarked. A
  survivor gets a test that kills it, or its code is deleted, or, when
  nothing observable changes, it is marked equivalent: for gremlins
  `//nomutant:<type> <reason>` on its line (`<type>` as gremlins' flag names
  it, `conditionals-boundary`), or, for a `const` declaration, as the last
  line of its doc comment, which covers the whole declaration and which
  godoc hides; for the script its key and why in
  `testdata/mutation/equivalent.txt`. The tests run without `-race`, so a
  mutant whose only effect is a data race lives and is judged by hand.

## Conventions

- **Generated code is generated.** `.pb.go` files come from `buf generate`
  (`buf.yaml`, `buf.gen.yaml`); CI regenerates them and fails on a diff. gRPC
  stubs are generated for the node protocol only.
- **Errors are values with what a caller needs:** `LinkError` with `Peer`
  and `Unsent`, `ExitError` with the reason, `RemoteError` matching by
  message; sentinels (`ErrNoProc`, `ErrNoConnection`, `ErrType`,
  `ErrLinkBusy`, `ErrMailboxFull`, `ErrNodeStopped`) are matched with
  `errors.Is`.

## Tooling caveats

- **Generic methods need Go 1.27** (`go.mod` says 1.27.1): `Addr.Call[R]`
  and `Node.Spawn[M]` do not compile on 1.26. A generic method satisfies no
  interface either, which is why `Caller` has one unexported method and the
  address calls.
- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`, where
  hooks and process functions have fixed signatures. v2.15's `errcheck`
  reports a received error left unused, and staticcheck refuses `_ = <-ch`:
  a test that only waits on such a channel says so with
  `//nolint:errcheck // reason`.
