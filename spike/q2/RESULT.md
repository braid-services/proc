# Q2: the mutation tool for Phase 2b

Spike for PLAN.md's Q2, run on floatdrop/grpcproc v0.17.0 (git archive) with
Go 1.27.3 on darwin/arm64, 14 cores. The root package's tests take 1.4 s
without `-race`. Nothing here touched either repository. Wall times are
inflated: a TLC model checker (the Q1 spike) held 2–5 cores through most
runs, and the load average reached 86.

## Recommendation

**go-mutesting's mutants (avito-tech fork,
v0.0.0-20261002081621-9ce5f731e321), run by `runner/mutate.sh`**, which
becomes `scripts/mutate.sh` in grpcproc/proc.

Its mutators remove statements and force conditions true or false; gremlins
flips operators. The core's invariants are mostly about a call that must
happen (`settle`, `Unlock`, `cancel`, `close`) and a condition that must
hold, and that is where the difference shows:

| Root package | gremlins v0.7.0 | go-mutesting + runner |
|---|---|---|
| Mutants | 539 | 1,778 |
| Lived | 48, on 41 lines | 321, on 222 lines |
| Lines where only it has a survivor | 10 | 191 |
| Not viable (does not build) | 26 | 311 |
| Wall time, 14 workers | 6 min 23 s | about 23 min (1.5 generating, 21.5 running) |

- Only gremlins (10 lines): `if err == nil` negated in `Stop` (node.go:681,
  724, 753) and five more negations (names.go:296, node.go:627, 1078, 1418,
  process.go:739), and `n.epochs[peer]++` turned into `--` (link.go:938,
  985). go-mutesting has no `==`/`!=` negation and no `++`/`--` swap; it
  removes those statements instead, and the removal is killed.
- Only go-mutesting (191 lines), on link.go for instance: the wait for
  settling to end in `admit` (894), the number a `Hello` gets (698), whether
  a late link the peer gave up ends the session (727, `serveLink`), `ended`
  in `supersede` (861), sealing the queue as a link half-closes (164,
  `writeLoop`), `l.cancel()` (205) and `scancel()` (539) removed, the
  `return` after a refused delivery removed (782); on node.go `l.close()`
  of the inbound links in `Stop` removed (708), the log, dead letter and
  `return` for an undecodable message removed together (1541, invariant
  I14), `req = proto.Clone(req)` removed (1156, the call path of
  `CopyLocal`); on queue.go `q.mu.Unlock()` removed from `offer`'s closed
  branch (110). Each is a line no test fails for when it changes; Phase 2b
  will find some equivalent.
- Both: 31 lines, among them the session counters (link.go:939
  `settling++`, 1013 `settle`'s `== 0`) and the `lastIn` check (722).

Of go-mutesting's 321 survivors, 95 only change a number (`1 << 20` to
`1 << 21`, base 10 to 11 in `FormatUint`, a channel buffer of 1 to 2) and 17
drop a log call: about a third is noise for the allow-list, or for
`--disable 'numbers/*'`, which would also drop the boundary checks numbers
make (`limit > 0` to `limit > 1`). The other 209 are Phase 2b's work.

gremlins' negations reach ten lines go-mutesting never does, for six
minutes a week. Running both is the most thorough; the plan's single tool
is go-mutesting.

go-mutesting is unusable as it ships, which is what the runner is for:

| go-mutesting alone | `runner/mutate.sh` |
|---|---|
| one mutant at a time, swapping the real file in place: queue.go alone took 400 s | `WORKERS` (default: every core) copies of the tree, jobs dealt round-robin |
| a mutant that does not build counts as killed (`go test` exits 1 for it, not the 2 it waits for) | compiles and vets each mutant's tests first (`go test -run '^$'`): `notviable` |
| a hang ends at `go test -timeout` and counts as killed | `TIMEOUT` per mutant, counted as `timeout` |
| `--blacklist` takes the MD5 of the whole mutated file, stale after any edit to that file | `ALLOW`: lines `key  why`. The key hashes the file, the changed lines and two lines around them, no line numbers: 1,776 keys for 1,778 mutants, one shared by three mutants of two identical blocks (node.go:725 and 754). Without the context lines, link.go alone had 19 keys shared by 55 mutants: removing `n.mu.Unlock()` on six different lines gave one key, so allowing one would have allowed all six |
| exits 0 whatever lives | exits 1 when a mutant lives that `ALLOW` does not name; writes `results`, `summary` and a diff per survivor to `OUT` |

What the runner cannot fix: 17% of go-mutesting's mutants do not build.
Its statement remover writes `x{}` for an operand of generic type (`_ =
q.in{}` for a `[]T` field; 100 mutants) and `_, _ = a, b` lines that do not
type-check (most of another 185); its arithmetic mutator subtracts strings
(26). They cost a compile each and count for nothing.

If owning ninety lines of shell is not worth it, gremlins alone is the
choice: it works as a CI gate out of the box (below), at the cost of the
191 lines.

## Candidates on queue.go

| | gremlins v0.7.0 | go-mutesting | ooze v0.2.0 |
|---|---|---|---|
| Installs, builds generic methods, runs synctest tests | yes | yes, but `x{}` above | yes |
| Mutants | 37 | 135 (+4 duplicates) | 96 |
| Killed / lived / not viable / timed out | 32 / 5 / 0 / 0 | 102 / 21 / 12 / 0 | 75 / 21 / not measured / 0 |
| Wall time | 26.6 s (14 workers) | 400 s (serial, in place) | 168–193 s; single mutants ran 140 s, with no timeout of its own |
| Mutators | operator flips: boundary, negation, arithmetic, `++`/`--`, negatives | statement, branch and expression removal, comparison, arithmetic, numbers | comparison, arithmetic, numbers, loop and range break |
| Survivors only it found | none | removed `q.mu.Unlock()` in `offer`'s closed branch (110); removed `q.peak.Store(n)` (171); `q.stamped` forced `true` | — |
| Equivalent-mutant allow-list | `//nomutant:<type> reason` on the line, block or file | `--blacklist`, MD5 of the whole mutated file | none: a score threshold only |
| Fails CI by itself | yes: `--threshold-efficacy 100` | no | yes: `WithMinimumThreshold` |
| Footprint | external binary | external binary | a library: a `mutation`-tagged test in the package and a `go.mod` requirement, which the core's two-dependency rule forbids |

On queue.go every line where a gremlins mutant lived (80, 98, 173, 176) also
has a go-mutesting mutant that lived; not the other way round. (In the
runner's whole-package run queue.go shows 94 killed and 8 timed out: the 8
hang, and go-mutesting alone counted them killed at its 10 s timeout.)

### "Killed" can be a build failure, in all three

All three mean to tell a mutant that does not build from a kill by `go test`
exiting 2. It never does: `go test` exits 1 for a build error, a failing test
and a vet error alike (checked in `exitcode/`). So each counts a mutant that
does not compile as killed. The queue.go figures above for gremlins and
go-mutesting come from runs through `shim/go`, which compiles and vets the
tests first and exits 2 when that fails:

- go-mutesting's raw run reported 114 killed; 12 do not compile: nine `x{}`,
  two `q.out[:-1]`, one drops the only use of `time`.
- gremlins' ARITHMETIC_BASE turns string concatenation `+` into `-`: all 26
  of the package's non-viable mutants (14 in pid.go's `String` methods).
- ooze treats any non-zero exit as killed.

A gate of "no unexplained survivor" is not fooled by this, since a mutant
that does not build never lives; the kill rate is inflated, and the run
time.

## Whole package

### go-mutesting through the runner

Every non-test file of the root package (there are no `.pb.go` files in
it), 14 workers, `TIMEOUT=60s`. The run was stopped twice by a signal from
outside (SIGTERM, then signal 16), not by the runner: the 1,377 mutants
done before the second stop are `results.part1`, the other 401 ran with
`runner/resume.sh` (416 s); `results` is all 1,778. The runner exited 1, as
the gate should with survivors and no `ALLOW`.

| File | Killed | Lived | Timed out | Not viable |
|---|---|---|---|---|
| addr.go | 12 | 4 | 0 | 5 |
| admit.go | 25 | 3 | 0 | 9 |
| events.go | 23 | 5 | 3 | 4 |
| hooks.go | 37 | 3 | 0 | 8 |
| info.go | 4 | 2 | 0 | 3 |
| link.go | 277 | 89 | 34 | 32 |
| names.go | 30 | 13 | 5 | 9 |
| node.go | 290 | 106 | 36 | 118 |
| pid.go | 1 | 7 | 0 | 14 |
| process.go | 242 | 68 | 25 | 97 |
| queue.go | 94 | 21 | 8 | 12 |
| **all 1,778** | **1,035** | **321** | **111** | **311** |

Each survivor, by file and line with its change, is in
`runner-all/survivors.txt`; its diff is `runner-all/diffs/<key>.diff`.

### gremlins

Through the shim, 14 workers, 6 min 23 s. Efficacy 90.1%.

| File | Killed | Lived | Timed out | Not viable | Not covered |
|---|---|---|---|---|---|
| addr.go | 8 | 0 | 0 | 0 | 0 |
| admit.go | 5 | 0 | 0 | 2 | 1 |
| events.go | 7 | 1 | 0 | 0 | 1 |
| hooks.go | 8 | 0 | 0 | 2 | 0 |
| info.go | 2 | 1 | 0 | 3 | 0 |
| link.go | 120 | 14 | 7 | 3 | 0 |
| names.go | 8 | 2 | 1 | 2 | 1 |
| node.go | 138 | 17 | 4 | 0 | 0 |
| pid.go | 3 | 0 | 0 | 14 | 0 |
| process.go | 107 | 8 | 12 | 0 | 0 |
| queue.go | 32 | 5 | 0 | 0 | 0 |
| **all 539** | **438** | **48** | **24** | **26** | **3** |

Timed out: mutants that hang the tests, detected but not counted as kills.
Not covered: constant expressions (admit.go:58, events.go:15, names.go:95).
Each survivor is in `gremlins-survivors.txt`. Its 48 include invariants
I04, I05 and I08 of the plan: `n.settling[peer]++` and `n.epochs[peer]++`
turned into `--` (link.go:938, 939, 985), `settle`'s `== 0` negated (1013),
and the check that a new incarnation's session count starts from 0
(`peer.Incarnation > n.newest[...]`, 691) negated.

## For CI

The weekly job with the recommendation:

```sh
go install github.com/avito-tech/go-mutesting/cmd/go-mutesting@v0.0.0-20261002081621-9ce5f731e321
ALLOW=testdata/mutation/equivalent.txt TIMEOUT=120s \
  scripts/mutate.sh . "$RUNNER_TEMP/mutation"
```

It exits 1 on a mutant that lives and whose key is not in
`testdata/mutation/equivalent.txt` (`key  why`, as the plan has it), and
the diff of each survivor is in `$RUNNER_TEMP/mutation/diffs/<key>.diff`,
to upload as an artifact. `OUT` must be outside the tree, which each worker
copies. On Linux the worker count falls back to `nproc`. Here it took about
23 minutes on 14 cores; on a 4-core runner expect well over an hour, inside
the 6-hour job limit. The runner has no resume: `runner/resume.sh` was
written here for the stopped run and is not part of the proposal.

With gremlins instead, or beside it:

```sh
go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash \
  --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 \
  --output mutation.json .
```

It exits 10 (`ERROR: below efficacy-threshold`) on a mutant that lives
unless its line carries `//nomutant:<type> <reason>`; checked, the directive
skips that mutator type on that line only (the boundary mutant at
queue.go:173 became SKIPPED, the negation on the same line still LIVED).
`--exclude-files '/'` keeps it to the root package.

## Files

- `RESULT.md`: this file.
- `runner/mutate.sh`: the runner; `runner/resume.sh`: runs `OUT/jobs.rest`
  after a stop; `runner/compare.sh`: survivor lines of one file, split by
  whether gremlins also has one there; `runner/table.sh`: the per-file
  table.
- `runner-all/`: the package run: `results` (all 1,778), `results.part1`,
  `jobs`, `jobs.rest`, `summary` (of the resumed part), `survivors.txt`,
  `diffs/`, `mutants/`; `runner-all.log`, `runner-all-rest.log`.
- `runner-link/`: an earlier run over link.go, stopped at 426 of 432
  (`results.partial`, `diffs/` keyed by the earlier context-free key,
  `compare.txt`).
- `gremlins-all.json`, `gremlins-all.log`, `gremlins-survivors.txt`: gremlins
  over the package; `gremlins-queue*.{json,log}`: queue.go, raw and through
  the shim; `gremlins-directive.log`: the `//nomutant` and threshold check.
- `mutesting-queue.log`, `mutesting-queue-shim.log`, `src/report.json`:
  go-mutesting alone on queue.go.
- `ooze-queue.log`, `src-ooze/mutation_test.go`: ooze on queue.go.
- `shim/go`: the `go` that exits 2 for a mutant that does not build;
  `exitcode/`: the `go test` exit-code check.
- `pristine/`, `src-runner/`: v0.17.0 trees the runs read; `bin/`: the
  installed tools.
