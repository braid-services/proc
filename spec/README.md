# A model of links and sessions

`sessions.qnt` models, in [Quint](https://quint-lang.org) 0.35.0, how two
nodes link and count their sessions, as `link.go` and `node.go` do on main:
`Disconnect` and Membership reporting the newest incarnation gone take the
links and never lift the incarnation fence (`docs/DESIGN.md`, The fence
never lifts). TLC checks it
over its whole state space within the bounds below; `replay.qnt` replays the
traces of known bugs with Quint's own evaluator.

| File | What it holds |
|---|---|
| `sessions.qnt` | the model (module `sessions`), its properties and witnesses, and the instances checked: `watches`, `calls`, `messages`, `noCounts`, `noLastIn`, `noSettling`, `forgetNewest` |
| `replay.qnt` | traces replayed step by step, each against a variant with a bug, where it breaks a property, and against the code as it is, where it does not |
| `run.sh` | every check, with the outcome each must have |

A change to a Go function named below changes the model in the same pull
request.

## What is modelled

Two nodes, A and B, each with an incarnation, and per peer an outbound link
(`out`, the stream it dialed and only writes), an inbound link (`inb`, the
stream the peer dialed), a dial under way, `epochs`, `newest`, `lastIn` and
`n.hellos`, and `settling`. Up to `MAX_LINKS` streams, each with both ends'
states, which close and notice apart, a flag for a break under both ends, the
dialer's count in its metadata, the count and number of the server's
`Hello`, and the messages on it. Each node may restart up to `MAX_INC - 1`
times.

On top of that, one of three things A asks of B, chosen per instance:

- a monitor (`WATCH`): its request, B's watcher, its `Down`;
- a call (`CALL`): its entry in `n.pending`, its request, B's process
  holding it, its reply;
- `MSGS` messages from a process of A to one of B.

Only A asks, so B is always the owner: the network actions treat both nodes
alike, and a behaviour with the roles swapped is the mirror of one checked.

| Action | Go |
|---|---|
| `Dial(n)` | `getOut`, `dialFor` and `dial`: a send with no link starts a dial, whose metadata carries the count |
| `ServeHello(m, k)` | `serveLink` up to its `Hello`: `helloSession` (`stale`, the `Hello`'s count, the larger, its own taken as 0 for an incarnation not met), `n.hellos` |
| `ServeHelloFails(m, k)` | `serveLink` returning when `stream.Send` of its `Hello` fails: the stream broke, or its dialer gave up, first; its server end closes |
| `ServeInstall(m, k)` | `installIn`: one turn of `admitIn`'s loop (the wait for `settling`, the `lastIn` refusal, `errGivenUp`, and its session end, `errUnread`; `stale`; `supersede` with `replace`, which, if it took links, sends the link round again); then `putIn`, the peer's `in` and `lastIn` |
| `FinishDial(n)` | `finishDial`: one turn of `admitOut` (the wait for `settling`, `supersede`), then `overtook` (`dialOp.disconnected`, `errSessionEnded`), then `putOut` (the peer's `out`) |
| `DialFail(n)` | `dial` failing: refused before the `Hello`, or the stream broke |
| `Break(k)` | a partition or a transport error under one stream |
| `OutNotice(n)` | `outLost`: the peer is declared down only with no inbound link left |
| `InNotice(m)` | `inLost` (the reader's `Recv` failing): `takeLinks` |
| `LinksLost(n)` | `linksLost`, and `outLost`'s down case after it: `peerDown` (`nodeDown`), then `settle` |
| `Disconnect(n)` | `Node.Disconnect`: `takeLinks`, the dial marked `disconnected`, `newest` kept |
| `MemberGone(n)` | `memberEvent`'s `judgeMember` for the newest incarnation reported gone: `takeLinks`, `newest` kept, a dial left alone |
| `Restart(n)` | a node replaced by a new incarnation: fresh state, its streams closed at its ends |
| `PlaceWatch`, `RecordWatch`, `SendDown`, `DeliverDown` | `placeWatch` and `monitor`; `dispatch` to `deliverMonitor`; `down` and `route`; `dispatch` to `deliverDown` |
| `CallRemote`, `ReceiveCall`, `Reply`, `DeliverReply` | `callRemote`; `dispatch` to `deliver`; `reply` and `route`; `dispatch` to `deliverReply` |
| `Send`, `DeliverMsg` | a send over `getOut`'s link; `dispatch` to `deliver` |

The pure helpers stand for `supersede` (with `meet`), `takeLinks` and
`nodeDown`. `supersede` is no longer one atomic step where it takes links:
`takeLinks` counts a teardown in `settling`, `LinksLost` carries it out, and
until then no link goes in either way, as `admitIn` and `admitOut` wait on
`settled`. A monitor fires, and a call fails, at `LinksLost`, not when the
links are taken; `nodeDown` matches by peer name, so without the wait it
would reach what a new link carried in meanwhile (`noSettling`).

## What is not

- A third node; more than one monitor or call at a time; messages from B.
- `DialBackoff` and young links (`failedDial`, `backedOff`, `forget`), `Stop`,
  `Config.Admit` and `Policy`, `MaxQueued`, mailboxes, the protocol version.
- Link events: `announcing`, `linkUp`, `linkDown`, and the count `serveLink`
  keeps in `settling` until a new link is announced.
- Membership reporting a peer up: `judgeMember` meeting a newer incarnation
  and resetting its count. Only "the newest is gone" is modelled.
- `placeWatch` cutting the peer's link when the watch gets no link (I38):
  B's watches of A's processes, which it is for, are not modelled.
- `routeOrCut` cutting the link a request came by when its answer cannot be
  routed (I13), and the answers `dispatch` makes itself (no such process,
  wrong type), queued on a dial. `SendDown` and `Reply` take B's link when it
  has one; a `Down` or a reply routed over a new dial is the same step after
  `FinishDial`.
- Finer interleavings, each of which the model takes as one step: a dial
  reads the count when it starts, where `dial` reads it after resolving
  the address and before opening the stream;
  `serveLink` judges a link and numbers its `Hello` together, where Go
  numbers it after letting go of `n.mu`; `takeLinks` closes the streams,
  where `linksLost` closes them after letting go of `n.mu`, so the peer may
  notice a moment sooner than it could.
- Refs reused across incarnations: a reply to a caller that restarted is
  dropped (the call is `gone`), as `dispatchReply`'s incarnation check does.
- Liveness under fairness (`docs/DESIGN.md`'s Open work). A lost `Down` or
  a lost call is a safety property here instead: a state where the answer
  can no longer come and nothing is left to end the session (`Stuck`).

## Properties

Each is an invariant of every reachable state; `Safety` is all of them.

| Property | ID | Says |
|---|---|---|
| `Agreement` | I08 | whenever the session is quiet (both links up at both ends, no dial), the two ends' counts are equal |
| `Consistent` | | the peers' `out` and `in` hold open ends of streams the node and its peer dialed, and a stream open at both ends joins the two nodes' current incarnations |
| `NoStaleOut` | I08 | no node keeps an outbound link whose server end the peer closed while it reads a live inbound link from the peer |
| `Fenced` | I09 | a node's links are with the newest incarnation of the peer it has seen |
| `NoLostDown` | I21 | a monitor whose request or `Down` is on a link never read again, or whose watcher B dropped, is never left with A's session `Stuck`: it fires when the session ends |
| `NoLostCall` | I30 | a pending call whose request or reply is on a link never read again, or whose callee restarted holding it, is never left with A's session `Stuck`: it fails when the session ends |
| `InOrder` | I01 | B's process gets the messages of a process of A in the order sent |

`Stuck` says A's session with B will not end by itself: no teardown of it
is under way; A's link to B is alive, so B reads on; A's link from B is
alive or absent, so A notices nothing; and no link is on its way in either
way.

## Witnesses

A property that no state can break may hold because nothing reaches the
states it is about. Each witness is a state that must be reachable; TLC is
asked to find it (`quint verify --observation`). The two
`...AfterHelloFailed` witnesses also ask for a past, kept in the ghost
`helloFailed`: `Stuck` needs every link out of `new` and `hello`, so a
stream that ended before its `Hello` must leave `new` (`ServeHelloFails`),
or the lost-answer properties would hold vacuously in every state after it.

| Witness | Instance | For | The state |
|---|---|---|---|
| `Quiet` | `watches` | `Agreement`, `Consistent` | both links up at both ends, no dial |
| `QuietAfterEnd` | `watches` | `Agreement` | quiet, after a session ended |
| `QuietAfterRestart` | `watches` | `Agreement` | quiet, after a restart |
| `OutGivenUp` | `watches` | `NoStaleOut` | a node's outbound link closed by the peer while its inbound link is still read: the premise, but for the dialer's end of the inbound link |
| `HeldStale` | `watches` | `Fenced` | a link from an incarnation older than one met, held in `serveLink` |
| `DownLost` | `watches` | `NoLostDown` | a `Down` on a link never read again while A's link to B is alive |
| `DownDelivered`, `MonitorFired` | `watches` | `NoLostDown` | the `Down` delivered; the monitor fired as `noconnection` |
| `DownLostAfterHelloFailed` | `watches` | `NoLostDown` | `DownLost`, after a stream ended before its `Hello`, with no link on its way in |
| `ReplyLost` | `calls` | `NoLostCall` | a reply on a link never read again while A's link to B is alive |
| `CallAnswered`, `CallFailed` | `calls` | `NoLostCall` | the call answered; failed with the session |
| `ReplyLostAfterHelloFailed` | `calls` | `NoLostCall` | `ReplyLost`, after a stream ended before its `Hello`, with no link on its way in |
| `UnreadEnds` | `calls` | `NoLostCall` | a link held behind a later one, in the session its `Hello` named: refusing it ends the session |
| `OrderAcrossLinks` | `messages` | `InOrder` | a message delivered after an earlier one that came over another link |
| `HeldBehind` | `messages` | `InOrder` | a link with messages held behind a later one that went in |

## Variants

Each takes one fix or mechanism out of the code as it is, and must fail.

| Instance | Switch | What it stands for | Must break |
|---|---|---|---|
| `noCounts` | `COUNTS`, `DROP_ENDED` false | no session counts on either end | `NoLostDown` |
| `noLastIn` | `LAST_IN` false | no `lastIn` | `InOrder` |
| `noSettling` | `SETTLE` false | a link goes in while a teardown is under way: no wait on `settled` in `admitIn` and `admitOut` | `NoLostDown` |
| `forgetNewest` | `FORGET` true | a `Disconnect` that forgets `newest` | `NoLostDown` |

## Bounds and the state space

Two nodes, two incarnations each (`MAX_INC = 2`), three links in all
(`MAX_LINKS = 3`), and one monitor, one call, or two messages. The bugs
above need no more: the lack of counts, of `lastIn` and of `settling` need
two links, forgetting `newest` three.

Quint's TLC backend takes no `VIEW` and no `SYMMETRY` (its configuration
sets workers and memory only), so the reduction is in the model:

- **A normal form.** Each step's state goes through `norm`, which forgets
  what no action and no property reads again: a link with both ends closed
  becomes `Dead`, and a reference to it 0 (itself a `Dead` link); a field is
  cleared once the ends that read it moved on (the metadata count once the
  link is judged, the `Hello`'s once the dial is done, the messages once the
  server end closed); `lastIn` and `n.hellos` start over when no link is held
  in `serveLink`, since every `Hello` to come is numbered after all those
  before; the ghosts of `InOrder` are cleared once no message from that
  incarnation can come. States that differ only there are one.
- **Symmetry by construction.** Only A asks, so the mirror image of each
  behaviour is not explored again.
- **One payload per instance.** The monitor, the call and the messages do
  not change the session state, so each is checked in an instance of its
  own, and the state spaces add rather than multiply.

Measured with `spec/run.sh` (the whole run: 44 minutes), TLC from Apalache
0.62.4's distribution on OpenJDK 21, 4 workers at `nice -n 19`, on an Apple
M3 Max (14 cores). Times include compiling the model; the depth of a run
that stops at a state is how far its search had gone, and the steps are the
trace TLC printed (with several workers TLC is not strictly breadth-first, so
a trace may be a step or two longer than the shortest). The same checks run
again take up to a fifth longer or shorter.

| Check | Outcome | Distinct states | Depth | Time |
|---|---|---|---|---|
| `watches`: `Agreement`, `Consistent`, `NoStaleOut`, `Fenced`, `NoLostDown` | hold | 3,191,959 | 28 | 6 min 16 s |
| `calls`: `Agreement`, `Consistent`, `NoStaleOut`, `Fenced`, `NoLostCall` | hold | 3,196,053 | 28 | 5 min 44 s |
| `messages`: `Agreement`, `Consistent`, `NoStaleOut`, `Fenced`, `InOrder` | hold | 5,265,427 | 31 | 9 min 58 s |
| `watches`: `Quiet` | reached in 8 steps | 16,792 | 10 | 7 s |
| `watches`: `QuietAfterEnd` | reached in 13 steps | 646,495 | 15 | 52 s |
| `watches`: `QuietAfterRestart` | reached in 9 steps | 21,608 | 11 | 7 s |
| `watches`: `OutGivenUp` | reached in 7 steps | 6,825 | 9 | 6 s |
| `watches`: `HeldStale` | reached in 6 steps | 1,625 | 8 | 6 s |
| `watches`: `DownLost` | reached in 11 steps | 194,742 | 13 | 17 s |
| `watches`: `DownLostAfterHelloFailed` | reached in 16 steps | 1,072,041 | 17 | 1 min 29 s |
| `watches`: `DownDelivered` | reached in 12 steps | 384,901 | 14 | 29 s |
| `watches`: `MonitorFired` | reached in 6 steps | 2,483 | 9 | 6 s |
| `calls`: `ReplyLost` | reached in 11 steps | 194,523 | 13 | 17 s |
| `calls`: `ReplyLostAfterHelloFailed` | reached in 16 steps | 1,071,605 | 17 | 1 min 25 s |
| `calls`: `CallAnswered` | reached in 12 steps | 390,400 | 14 | 30 s |
| `calls`: `CallFailed` | reached in 6 steps | 2,393 | 8 | 6 s |
| `calls`: `UnreadEnds` | reached in 7 steps | 4,235 | 9 | 6 s |
| `messages`: `OrderAcrossLinks` | reached in 16 steps | 2,351,486 | 18 | 3 min 22 s |
| `messages`: `HeldBehind` | reached in 8 steps | 17,286 | 10 | 6 s |
| `noCounts`: `NoLostDown` | breaks in 13 steps | 517,838 | 15 | 43 s |
| `noLastIn`: `InOrder` | breaks in 16 steps | 2,340,050 | 18 | 3 min 19 s |
| `noSettling`: `NoLostDown` | breaks in 12 steps | 277,429 | 14 | 26 s |
| `forgetNewest`: `NoLostDown` | breaks in 17 steps | 4,953,766 | 20 | 7 min 48 s |

`DownLostAfterHelloFailed`'s trace is replayed as `helloFailsTest`: A's
first stream breaks before its `Hello` and B's `serveLink` returns, then
B's `Down` is lost on a link that broke while nothing is on its way in, and
only A's notice of that link ends the session and fires the monitor.

The traces of the variants:

- `noCounts` (with Membership where `replay.qnt` has `Disconnect`): A takes in B's link, then Membership reports B gone, and A
  takes its links; A's own link to B goes in at B, which, with no count to
  say A ended a session, ends none and keeps its link to A, closed at A's
  end. A's monitor goes over A's link, and B's `Down` over the closed one.
  `replay.qnt` has the `Disconnect` version (`noCountsLostDownTest`).
- `noLastIn`: A sends message 1 over its link, which B holds in
  `serveLink`; A's `Disconnect` gives it up, and A sends message 2 over its
  next link, which B takes in and reads. The held link then goes in, its
  `supersede` replacing the newer one, and message 1 comes after 2
  (`lastInMisorderTest`).
- `noSettling`: A's first incarnation's late link goes in at B and is
  noticed dead, and B's teardown of that session is under way when the
  second incarnation's link comes in. Without the wait it goes in, and A's
  new monitor is recorded on it; then the teardown's `nodeDown`, which
  matches by peer name, drops that watcher, and A's session, up, has
  nothing left to end it (`settlingDropsWatchTest`; `settlingWaitsTest` is
  the same trace with the wait).
- `forgetNewest`: A's dial reaches B's first incarnation, which is then
  replaced; A takes in the second's link and meets it. `Disconnect` takes the
  links and forgets `newest`, and the dial it marked, judged by `admitOut`
  after the lift, meets the replaced incarnation as a restart and takes its
  count, 0: the session `Disconnect` ended is forgotten. A's next link tells
  B nothing, B keeps its link to A, closed at A's end, and the `Down` goes on
  it (`forgetNewestDialLostDownTest`; `forgetNewestLostDownTest` is the
  first model's path, through a held inbound link).

For comparison, the first model's trial `keepNewestMemberKeep3` (the same
bounds and one monitor, but no normal form, no `settling`, no `lastIn`, and
`Disconnect` dropping a dial at once) had 4,182,784 distinct states at depth
26, in 2 min 28 s at 4 workers.

## Commands

Quint 0.35.0 (`npm install --global @informalsystems/quint@0.35.0`) and,
for TLC, Java 17 or later. `quint verify --backend tlc` downloads Apalache's
distribution, which holds TLC, into `~/.quint` on first use.

```sh
spec/run.sh quick    # typecheck and replays, Node alone: seconds
spec/run.sh          # that, then every TLC check above
```

`run.sh` exits 0 only when every property holds, every witness is reached
and every variant fails. `QUINT` names the quint command, `WORKERS` the TLC
workers (4), `OUT` where TLC's logs go. One check by hand:

```sh
quint verify --backend tlc --main watches --invariant Agreement,Consistent,NoStaleOut,Fenced,NoLostDown spec/sessions.qnt
quint verify --backend tlc --main watches --observation DownLost spec/sessions.qnt
quint verify --backend tlc --main noLastIn --invariant InOrder spec/sessions.qnt   # must report a violation
quint test --backend typescript --main replayNoLastIn spec/replay.qnt
```

A violation's trace names each step's action; `quint test` replays one
written down as `init.then(...)` in `replay.qnt`.

CI (`.github/workflows/model.yml`) runs `spec/run.sh quick` on every push and
pull request, and `spec/run.sh` weekly and on demand.
