#!/usr/bin/env bash
# Checks the model of links and sessions (README.md says what each check is).
#
#   spec/run.sh quick   typecheck, and replay the traces in replay.qnt (Node only)
#   spec/run.sh         that, then TLC: every property of the code as it is
#                       must hold, every witness must be reached, and every
#                       bug variant must fail
#
# QUINT is the quint command (default: quint), WORKERS the TLC workers
# (default: 4), OUT the directory for TLC's logs (default: a new temporary
# one). TLC needs Java 17 or later. It exits 0 only when every check came
# out as expected.
set -uo pipefail

spec=$(cd "$(dirname "$0")" && pwd)
read -r -a quint <<<"${QUINT:-quint}"
workers=${WORKERS:-4}
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

echo "== typecheck"
for f in sessions.qnt replay.qnt; do
  "${quint[@]}" typecheck "$spec/$f" || fail "typecheck $f"
done

echo "== replays"
for m in replayWatches replayCalls replayMessages replayNoCounts replayNoLastIn replayNoSettling replayForgetNewest; do
  "${quint[@]}" test --backend typescript --main "$m" "$spec/replay.qnt" || fail "quint test --main $m"
done

if [ "${1:-}" = quick ]; then
  [ "$failures" -eq 0 ] && echo "ok" || echo "$failures failed"
  [ "$failures" -eq 0 ]
  exit
fi

out=${OUT:-$(mktemp -d)}
mkdir -p "$out"
echo "{\"workers\": $workers}" >"$out/tlc.json"
echo "== TLC, $workers workers, logs in $out"

# tlc <log> <module> <args...>: one run from $out, where Apalache leaves its
# files, at the lowest priority. It prints what TLC reports.
tlc() {
  local log=$out/$1 mod=$2
  shift 2
  local start=$SECONDS
  (cd "$out" && nice -n 19 "${quint[@]}" verify --backend tlc --main "$mod" \
    --tlc-config "$out/tlc.json" --verbosity 3 "$@" "$spec/sessions.qnt") >"$log" 2>&1
  local code=$?
  local states depth
  states=$(grep -Eo '[0-9]+ distinct states found' "$log" | tail -1 | cut -d' ' -f1)
  depth=$(grep -Eo 'depth of the complete state graph search is [0-9]+' "$log" | grep -Eo '[0-9]+$')
  echo "     ${states:-?} distinct states, depth ${depth:-?}, $((SECONDS - start)) s"
  return $code
}

# hold <module> <invariant...>: TLC explores every state and finds none
# that breaks them.
hold() {
  local mod=$1
  shift
  local invs
  invs=$(IFS=,; echo "$*")
  echo "-- $mod: $* hold"
  if tlc "$mod-hold.txt" "$mod" --invariant "$invs" && grep -q 'No error has been found' "$out/$mod-hold.txt"; then
    echo "     ok"
  else
    fail "$mod: $* (see $out/$mod-hold.txt)"
  fi
}

# reach <module> <witness>: TLC finds a state where it holds.
reach() {
  local mod=$1 obs=$2
  echo "-- $mod: $obs is reached"
  if tlc "$mod-$obs.txt" "$mod" --observation "$obs" && grep -q "Observed $obs" "$out/$mod-$obs.txt"; then
    echo "     ok"
  else
    fail "$mod: $obs not reached (see $out/$mod-$obs.txt)"
  fi
}

# breaks <module> <invariant>: TLC finds a state that breaks it.
breaks() {
  local mod=$1 inv=$2
  echo "-- $mod: $inv breaks"
  tlc "$mod-$inv.txt" "$mod" --invariant "$inv"
  if grep -q 'Invariant q_inv is violated' "$out/$mod-$inv.txt"; then
    echo "     ok, as expected"
  else
    fail "$mod: $inv held, or TLC failed (see $out/$mod-$inv.txt)"
  fi
}

hold watches Agreement Consistent NoStaleOut Fenced NoLostDown
hold calls Agreement Consistent NoStaleOut Fenced NoLostCall
hold messages Agreement Consistent NoStaleOut Fenced InOrder

for w in Quiet QuietAfterEnd QuietAfterRestart OutGivenUp HeldStale DownLost DownLostAfterHelloFailed DownDelivered MonitorFired; do
  reach watches "$w"
done
for w in ReplyLost ReplyLostAfterHelloFailed CallAnswered CallFailed UnreadEnds; do
  reach calls "$w"
done
for w in OrderAcrossLinks HeldBehind; do
  reach messages "$w"
done

breaks noCounts NoLostDown
breaks noLastIn InOrder
breaks noSettling NoLostDown
breaks forgetNewest NoLostDown

[ "$failures" -eq 0 ] && echo "ok: every check as expected" || echo "$failures failed"
[ "$failures" -eq 0 ]
