# Q1 spike: Quint or TLA+ for the model of links and sessions

**Recommendation: Quint**, checked with its TLC backend for the exhaustive
runs, with `quint test` replays as fast CI checks. The spike model found a
gap in v0.17.0's protocol that the fuzzer has not found (see "A finding").

## What was modelled

`sessions.qnt`, one Quint module with four constants, instantiated as several
variants:

| Module | COUNT | DROP_ENDED | FORGET | Links | Meaning |
|---|---|---|---|---|---|
| `unfixed` | no | no | yes | 4 | before d6dade0: no session counts |
| `countOnly` | yes | no | yes | 4 | counts, but `finishDial` keeps a link opened in a session it ended since |
| `fixed`, `fixed3` | yes | yes | yes | 4, 3 | v0.17.0 |
| `keepNewest`, `keepNewest3` | yes | yes | no | 4, 3 | v0.17.0, but `Disconnect` keeps `newest` |
| `witnesses` | yes | yes | no | 3 | reachability checks for the above |

- COUNT: the dialer's count in metadata, the server's Hello `max(own, dialer's)`, its own taken as 0 for an incarnation it has not met; a larger count heard ends the session and is taken, never incremented (`supersede`).
- DROP_ENDED: `finishDial` drops a link whose Hello is below the dialer's count now (`errSessionEnded`).
- FORGET: `Disconnect` deletes `newest[peer]`, as `node.go` does.

State: two nodes; per node its incarnation, `epochs`, `newest`, `out`, `in`, the
dial under way; up to MAX_LINKS links, each with both ends' states (server:
new, hello, open, closed; dialer: dialing, open, closed), a broken flag, the
dialer's metadata count and the Hello count; one monitor and its Down.

Actions, each named after the Go function it stands for: `Dial` (getOut,
dial), `ServeHello` and `ServeInstall` (serveLink before and after its Hello),
`FinishDial` (finishDial with admit), `DialFail`, `Break` (a partition under
one link), `OutNotice` (outLost), `InNotice` (inLost), `Disconnect`, `Restart`
(a new incarnation; every link of the old one closes), `PlaceWatch`,
`RecordWatch`, `SendDown`, `DeliverDown`.

Left out: `settling` (the supersede loop is one atomic step), `lastIn`
(89c2f72), backoff, Membership, the order of messages on a link. Each is a
Phase 2c addition.

Properties (`val`s in `sessions.qnt`):
- **Agreement**: whenever both links of the session are up at both ends and
  no dial is under way (`Quiet`), the two counts are equal. A state
  invariant; "equal once quiet" is this, since quiet is a state.
- **Consistent**: a live outbound link is the peer's current inbound one.
- **NoStaleOut**: no node keeps an outbound link whose server end the peer
  closed while it reads a live inbound link from the peer.
- **NoLostDown**: no Down sits on a link its watcher does not read while the
  watcher's session stays up with nothing left to end it (no inbound link,
  none on its way in).
- **Witnesses**: `Quiet`, `Quiet` after a session ended, `Quiet` after a
  restart, a delivered Down, a fired monitor, a lost Down (that then fires):
  each must be reachable, or the properties above hold vacuously.

## What was checked

Quint 0.35.0, its TLC backend (TLC from Apalache 0.62.4's distribution) on
OpenJDK 21.0.13, 14 workers, Apple silicon, 14 cores.

| Variant | Property | Result | States (distinct) | Depth | Time |
|---|---|---|---|---|---|
| `unfixed` | NoLostDown | violated, the d6dade0 story | 4,214,630 | 16 | 31 s |
| `countOnly` | NoStaleOut | violated | 208,823 | 14 | 3 s |
| `countOnly` | NoLostDown | violated | 1,721,194 | 17 | 13 s |
| `fixed` | Safety (all four) | violated: NoStaleOut | 1,567,466 | 16 | 13 s |
| `fixed` | NoLostDown | violated | 10,276,716 | 19 | 229 s |
| `fixed3` | Agreement, Consistent | **hold, exhaustive** | 6,440,716 | 26 | 242 s |
| `fixed3` | NoStaleOut | violated | 490,926 | 14 | 12 s |
| `keepNewest3` | Safety (all four) | **hold, exhaustive** | 4,119,020 | 26 | 107 s |
| `witnesses` | each of six | reachable (as wanted) | | | 1-4 s each |

`quint test replay.qnt` replays the `fixed` counterexample step by step with
Quint's own evaluator (`staleOutTest`, `lostDownTest`), 0.1 s, no Java.

Apalache (`quint verify`, the default backend, symbolic and bounded) checked
`keepNewest3` against Safety to 6 steps: no error, in 468 s, against TLC's
107 s for the whole state space to depth 26. The bugs need 10 to 16 steps, so
Apalache is not the tool for this model; it stays available for an inductive
invariant later.

The random simulator (`quint run`, 3,500 traces/s) is no use here: in 20,000
traces of 30 steps it never reached `Quiet`, and in 20,000 it did not find
d6dade0's bug, which TLC finds in seconds. Every property below is checked
with TLC; the simulator only smoke-tests.

## The stretch: d6dade0 found again

Without counts (`unfixed`), TLC finds NoLostDown violated in 13 steps
(`tlc-unfixed.txt`; its first step, a restart of A, plays no part):

1. A dials B (link 1); B sends its Hello; A's dial completes; B installs link 1.
2. B ends its session with A (`Disconnect`; a partition does the same).
3. B dials A (link 2); A installs it, its own session untouched: no count says
   B ended one. B's dial completes.
4. B monitors a process on A over link 2; A records it.
5. The process exits; A sends the Down on link 1, which B closed. B's session
   stays up on link 2 with no inbound link: the monitor never fires.

That is FuzzScenario's report in d6dade0, step for step. And `countOnly`
shows why `finishDial`'s check is the second half of the fix: with counts but
without it, A's dial of link 1 completes after A took B's larger count from
link 2, and keeps the link B closed (10 steps).

## A finding: v0.17.0 can still lose a Down

`fixed` (v0.17.0 as modelled) violates NoStaleOut in 13 steps and NoLostDown
in 16 (`tlc-fixed.txt`, `tlc-fixed-lostdown.txt`, replayed in `replay.qnt`):

1. A (incarnation 1) dials B: link 1. A restarts as incarnation 2 and dials B
   again: link 2. B sends its Hello on both.
2. A's dial of link 2 completes; B installs link 2.
3. B calls `Disconnect(A)`: it takes the links (its count becomes 1) and
   deletes `newest[A]`.
4. B's `serveLink` for link 1, from the dead incarnation 1, was waiting in its
   loop (`settled.Wait`, then `continue`); it now runs `stale` and
   `supersede` again. With `newest[A]` gone, incarnation 1 is not stale: it
   counts as a restart, and B takes its count, 0. Link 1 goes in.
5. B dials A (link 3) with count 0, before it has noticed link 1 is dead. A's
   count is 0 too: A sees no ended session, keeps link 2 (which B closed) as
   its outbound link, and installs link 3. B meets incarnation 2 as newer than
   1, takes the Hello's 0, and drops link 1.
6. B monitors a process on A over link 3; A's Down goes on link 2 and is lost;
   B has no inbound link and nothing pending, so the monitor never fires.

The two counts agree throughout (Agreement holds exhaustively on `fixed3`):
they agree on a count that has forgotten a session. With `Disconnect` keeping
`newest` (`keepNewest3`), all four properties hold over the whole state space.
`memberEvent` deletes `newest` when Membership reports the peer gone, so it
likely opens the same path. This is a model result traced by hand against
`link.go` (serveLink's loop, supersede, meet) and `node.go` (Disconnect); it
needs a Go test that reproduces it before it is called a bug in the code.

## Friction

- **Property wording.** Two first drafts flagged legal transients (a Down
  judged at send time rather than at delivery; a broken link counted as one
  the peer gave up). Witnesses and `quint test` replays caught both within
  minutes; Phase 2c should keep both habits.
- **Strings are opaque** in Quint: no concatenation, so action labels would be
  records. Dropped: TLC names actions in its traces, and a label in the state
  multiplies distinct states.
- **Every variable is assigned in every step.** Solved by one state record and
  pure functions on it (`takeLinks`, `supersede`), which also reads like the Go.
- **The TLC backend hung once** on first use, after downloading Apalache (the
  node process idle, the Apalache server up): killed and rerun, then fine.
  It compiles through an Apalache server on port 8822.
- **TLC with many workers is not strictly breadth-first**: the `fixed`
  NoLostDown trace (16 steps) came after depth 19 was reached; traces are
  short, not always shortest.
- **Bounds.** Four links do not finish in minutes (over 10M distinct states at
  depth 19, queue growing); three links finish in 2-4 minutes. Phase 2c will
  want symmetry or a `VIEW` (Quint's `--tlc-config`) before adding settling and
  lastIn.
- **First use downloads ~190 MB** into `~/.quint` (Apalache's distribution and
  Quint's Rust evaluator).
- The generated TLA+ (`fixed.tla`, `quint compile --target tlaplus`) is fine
  for tools, not for hand maintenance: TLA+ stays available as an output,
  not as the source.

## What CI needs

- Node 18 or later (Node 26 used here); `npm install @informalsystems/quint@0.35.0`.
- Java 17 or later for the TLC and Apalache backends (OpenJDK 21 used).
- Cache `~/.quint` between runs (Apalache 0.62.4 and the evaluator).
- Not Apalache's bounded check for this model: 6 steps took 468 s.
- On every push, fast and Java-free:
  `quint typecheck spec/sessions.qnt && quint test spec/replay.qnt`.
- Nightly or weekly, with Java:
  `quint verify --backend tlc --main keepNewest3 --invariant Safety spec/sessions.qnt`
  (107 s on 14 cores; expect several minutes on a 4-core runner), and each
  witness and each known-bug variant, which must report a violation (exit 1),
  so CI inverts their exit code.

## Files

- `sessions.qnt`: the model and its variants.
- `replay.qnt`: the v0.17.0 counterexample as two `quint test` runs.
- `fixed.tla`: the `fixed` module compiled to TLA+.
- `tlc-*.txt`: TLC's output for each run in the table, traces included.
