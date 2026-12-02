#!/bin/bash
# Runs the jobs in OUT/jobs.rest that mutate.sh left when it was stopped,
# with mutate.sh's run loop, settings and output.
set -euo pipefail
SRC=$(cd "$1" && pwd)
OUT=$2
WORKERS=${WORKERS:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}
TIMEOUT=${TIMEOUT:-60s}
ALLOW=${ALLOW:-/dev/null}
mkdir -p "$OUT/work"
cp "$OUT/jobs.rest" "$OUT/jobs.run"

# Run: each worker takes every WORKERS-th job on its own copy of the tree.
run() {
	local w=$1 tree=$OUT/work/w$1
	cp -R "$SRC" "$tree"
	awk -v n="$WORKERS" -v w="$w" 'NR % n == w' "$OUT/jobs.run" | while read -r f m; do
		local orig=$SRC/$f key status log
		key=$(diff -U2 "$orig" "$m" | tail -n +3 | grep -v '^@@' | (echo "$f"; cat) | shasum | cut -c1-16) || true
		cp "$m" "$tree/$f"
		log=$OUT/work/w$w.log
		if ! (cd "$tree" && go test -count=1 -run '^$' . >"$log" 2>&1); then
			status=notviable
		elif (cd "$tree" && go test -count=1 -failfast -timeout "$TIMEOUT" . >"$log" 2>&1); then
			status=lived
			awk -v k="$key" '$1 == k {f = 1} END {exit !f}' "$ALLOW" && status=allowed
		elif grep -q 'panic: test timed out' "$log"; then
			status=timeout
		else
			status=killed
		fi
		cp "$orig" "$tree/$f"
		if [ "$status" = lived ] || [ "$status" = allowed ]; then
			{ echo "# $key $f $(basename "$m")"; diff -U1 "$orig" "$m" | tail -n +3 || true; } >"$OUT/diffs/$key.diff"
		fi
		echo "$status $key $f $(basename "$m")"
	done >"$OUT/work/w$w.results"
}

start=$(date +%s)
for ((w = 0; w < WORKERS; w++)); do run "$w" & done
wait
end=$(date +%s)

cat "$OUT"/results.part* "$OUT"/work/w*.results | sort -k3,3 -k4,4V >"$OUT/results"
{
	echo "wall: $((end - start))s"
	awk '{print $1}' "$OUT/results" | sort | uniq -c
	echo "lived by file:"
	awk '$1 == "lived" {print $3}' "$OUT/results" | sort | uniq -c | sort -rn
} | tee "$OUT/summary"
rm -rf "$OUT/work"
! grep -q '^lived ' "$OUT/results"
