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
only flips operators. The core's invariants are mostly about a call that
must happen (`settle`, `Unlock`, `cancel`) and a condition that must hold,
and on link.go, the session code, that difference is most of the result:

| link.go | gremlins | go-mutesting |
|---|---|---|
| Mutants | 144 | 432 (426 run) |
| Lived | 14, on 13 lines | 87, on 61 lines |
| Lines where only it has a survivor | 2 | 50 |

- Both: 11 lines, among them the session counters (939 `settling++`, 1013
  `settle`'s `== 0`), the `lastIn` check in `serveLink` (722) and the dial
  backoff.
- Only gremlins: 938 and 985, `n.epochs[peer]++` turned into `--`;
  go-mutesting has no `++`/`--` swap, and its removal of those statements is
  killed.
- Only go-mutesting, among others: the wait for settling to end in `admit`
  (894), the number a `Hello` gets (698), whether a late link the peer gave
  up ends the session (727, `serveLink`), `ended` in `supersede` (861),
  sealing the queue as a link half-closes (164, `writeLoop`), `l.cancel()`
  (205) and `scancel()` (539) removed, the `return` after a refused delivery
  removed (782). Each is a line no test fails for when it changes; some may
  turn out equivalent in Phase 2b.

Of link.go's 87, 22 only change a number (`1 << 20` to `1 << 21`, base 10
to 11 in `FormatUint`) and 8 drop a log call: about a third are noise, for
the allow-list or `--disable 'numbers/*'`.

go-mutesting is unusable as it ships, which is what the runner is for:

| go-mutesting alone | `runner/mutate.sh` |
|---|---|
| one mutant at a time, swapping the real file in place | `WORKERS` (default: every core) copies of the tree, jobs dealt round-robin |
| a mutant that does not build counts as killed (`go test` exits 1 for it, not the 2 it waits for) | compiles and vets each mutant's tests first (`go test -run '^$'`): `notviable` |
| timeout only through `go test -timeout`, counted as killed | `TIMEOUT` per mutant, `timeout` |
| `--blacklist` takes the MD5 of the whole mutated file, stale after any edit to that file | `ALLOW`: lines `key  why`, the key a hash of the file, the changed lines and two lines around them, no line numbers. 1,776 keys for the package's 1,778 mutants: one key is shared by three mutants of two identical blocks (node.go:725 and 754). Without the context lines, link.go alone had 19 keys shared by 55 mutants: removing `n.mu.Unlock()` on six different lines gave one key, so allowing one would allow all six |
| exits 0 whatever lives | exits 1 when a mutant lives that `ALLOW` does not name; `results`, `summary` and a diff per survivor in `OUT` |

Its own flaw it cannot fix: the statement remover writes `x{}` for an
operand of generic type (`_ = q.in{}` for a `[]T` field), which does not
compile; those come out `notviable`, wasted runs only.

If owning ninety lines of shell is not worth it, gremlins v0.7.0 is the
choice: it works as a CI gate out of the box (below), at the cost of every
line in the "only go-mutesting" list.

## Candidates on queue.go

| | gremlins v0.7.0 | go-mutesting | ooze v0.2.0 |
|---|---|---|---|
| Installs, builds generic methods, runs synctest tests | yes | yes, but `x{}` above | yes |
| Mutants | 37 | 135 (+4 duplicates) | 96 |
| Killed / lived / not viable / timed out | 32 / 5 / 0 / 0 | 102 / 21 / 12 / 0 | 75 / 21 / not measured / 0 |
| Wall time | 26.6 s (14 workers) | 400 s (serial, in place) | 168–193 s; single mutants ran 140 s, with no timeout of its own |
| Mutators | operator flips: boundary, negation, arithmetic, `++`/`--`, negatives | statement, branch and expression removal, comparison, arithmetic, numbers | comparison, arithmetic, numbers, loop and range break |
| Survivors only it found | none | removed `q.mu.Unlock()` in `offer`'s closed branch (queue.go:107); removed `q.peak.Store(n)` (171); `q.stamped` forced `true` | — |
| Equivalent-mutant allow-list | `//nomutant:<type> reason` on the line, block or file | `--blacklist`, MD5 of the whole mutated file | none: a score threshold only |
| Fails CI by itself | yes: `--threshold-efficacy 100` | no | yes: `WithMinimumThreshold` |
| Footprint | external binary | external binary | a library: a `mutation`-tagged test in the package and a `go.mod` requirement, which the core's two-dependency rule forbids |

On queue.go every line where a gremlins mutant lived (80, 98, 173, 176) also
has a go-mutesting mutant that lived; not the other way round.

### "Killed" can be a build failure, in all three

All three mean to tell a mutant that does not build from a kill by `go test`
exiting 2. It never does: `go test` exits 1 for a build error, a failing test
and a vet error alike (checked in `exitcode/`). So each counts a mutant that
does not compile as killed. The queue.go figures above for gremlins and
go-mutesting come from runs through `shim/go`, which compiles and vets the
tests first and exits 2 when that fails:

- go-mutesting's raw run reported 114 killed; 12 do not compile: nine `x{}`,
  two `q.out[:-1]`, one drops the only use of `time`.
- gremlins' ARITHMETIC_BASE turns string concatenation `+` into `-`: 26 of
  the package's mutants (14 in pid.go's `String` methods) do not compile.
- ooze treats any non-zero exit as killed.

A gate of "no unexplained survivor" is not fooled by this, since a mutant
that does not build never lives; the kill rate is inflated, and the run
time.

## Whole package

### go-mutesting through the runner

ALL_RESULTS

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
Each survivor with its line is in `gremlins-survivors.txt`. Its 48 include
invariants I04, I05 and I08 of the plan: `n.settling[peer]++` and
`n.epochs[peer]++` turned into `--` (link.go:938, 939, 985), `settle`'s
`== 0` negated (1013), and the check that a new incarnation's session count
starts from 0 (`peer.Incarnation > n.newest[...]`, 691) negated.

## For CI

The weekly job with the recommendation:

```sh
go install github.com/avito-tech/go-mutesting/cmd/go-mutesting@v0.0.0-20261002081621-9ce5f731e321
ALLOW=testdata/mutation/equivalent.txt TIMEOUT=120s \
  scripts/mutate.sh . "$RUNNER_TEMP/mutation"
```

It exits 1 on a mutant that lives and whose key is not in
`testdata/mutation/equivalent.txt` (`key  why`, as the plan has it); the
diff of each survivor is in `$RUNNER_TEMP/mutation/diffs/<key>.diff`, to
upload as an artifact. `OUT` must be outside the tree, which each worker
copies. On Linux the worker count falls back to `nproc`.

With gremlins instead:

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
- `runner/mutate.sh`: the runner; `runner/compare.sh`: survivor lines of one
  file, split by whether gremlins also has one there.
- `runner-all/`: the runner over the package: `results`, `summary`,
  `diffs/`, `mutants/`; `runner-all.log`.
- `runner-link/`: an earlier run over link.go, stopped by a SIGTERM from
  outside at 426 of 432 (`results.partial`, `diffs/` keyed by the earlier,
  context-free key, `compare.txt`).
- `gremlins-all.json`, `gremlins-all.log`, `gremlins-survivors.txt`: gremlins
  over the package; `gremlins-queue*.{json,log}`: queue.go, raw and through
  the shim; `gremlins-directive.log`: the `//nomutant` and threshold check.
- `mutesting-queue.log`, `mutesting-queue-shim.log`, `src/report.json`:
  go-mutesting alone on queue.go.
- `ooze-queue.log`, `src-ooze/mutation_test.go`: ooze on queue.go.
- `shim/go`: the `go` that exits 2 for a mutant that does not build;
  `exitcode/`: the `go test` exit-code check.
