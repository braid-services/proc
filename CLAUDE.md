# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/proc` gives goroutines Erlang-style processes over gRPC:
typed mailboxes, `Send`, `Call`, `Monitor`, `Link` and `Exit`, the same
whether the target runs in this binary or on another node. It is the runtime
of the github.com/braid-services organization, whose modules are served at
braid.services, and nothing more: actors and
supervisors, pub/sub, the Inspector, groups, cron, leader election, sagas,
discovery and telemetry adapters, the CLI and the protoc plugin are
repositories of their own.

The code is moving here from floatdrop/grpcproc v0.17.0, which is frozen:
nothing is fixed there. [`PLAN.md`](PLAN.md) is the plan. Its decisions are
settled; its phases say what comes next and when each is done.
Read it before starting work, and keep it current: an open question that is
settled moves into the decisions table, and a phase's step that changes is
changed there first.

The architecture, the invariants and the testing strategy arrive with the
code in Phase 1.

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
- **Names on the wire say `braid`, names seen from Go say `proc`** (D5, D9):
  the proto package `braid.proc.v1` and the `braid-*` metadata keys; error
  prefixes `proc: ` and pprof label keys `proc.*`. Until Phase 1's second
  commit, the imported code still says `grpcproc`.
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
  release may break either; nothing is kept for compatibility with
  floatdrop/grpcproc (D8). The release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && go test -race -count=1 ./...
```

## Tooling caveats

- **Generic methods need Go 1.27** (`go.mod` says 1.27.1).
- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`, where
  hooks and process functions have fixed signatures.
