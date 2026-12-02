#!/bin/bash
# Mutation testing of one Go package: go-mutesting writes the mutants, this
# script runs them on WORKERS copies of the tree at once and classifies each:
#   killed      the package's tests failed
#   lived       they passed: a gap, or an equivalent mutant
#   notviable   the mutant does not build, or fails go test's vet
#   timeout     the tests ran past TIMEOUT
# A lived mutant whose key starts a line of ALLOW ("key  why it is
# equivalent") is counted as allowed instead. The key hashes the file, the
# removed and added lines and two lines around them, without line numbers,
# so it outlives edits elsewhere in the file. Exits 1 if any mutant lived
# that is not allowed.
#
# usage: mutate.sh SRC OUT [file.go ...]   (default: every non-test, non-.pb.go
# file of SRC's root package)
set -euo pipefail

SRC=$(cd "$1" && pwd)
OUT=$2
shift 2
WORKERS=${WORKERS:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}
TIMEOUT=${TIMEOUT:-60s}
ALLOW=${ALLOW:-/dev/null}
MUTESTING=${MUTESTING:-go-mutesting}

files=("$@")
if [ ${#files[@]} -eq 0 ]; then
	while IFS= read -r f; do files+=("$f"); done < <(cd "$SRC" && ls *.go | grep -v -e '_test\.go$' -e '\.pb\.go$')
fi

rm -rf "$OUT"
mkdir -p "$OUT/mutants" "$OUT/work" "$OUT/diffs"

# Generate: go-mutesting with no exec leaves every mutant in a temp folder.
gen=$OUT/work/gen
cp -R "$SRC" "$gen"
: >"$OUT/jobs"
for f in "${files[@]}"; do
	dir=$(cd "$gen" && "$MUTESTING" --no-exec --verbose --do-not-remove-tmp-folder "$f" 2>&1 |
		sed -n 's/^Save mutations into "\(.*\)"/\1/p')
	mkdir -p "$OUT/mutants/$f"
	for m in "$dir/$f".*; do
		case $m in *.original | *"*") continue ;; esac
		cp "$m" "$OUT/mutants/$f/"
		echo "$f $OUT/mutants/$f/$(basename "$m")" >>"$OUT/jobs"
	done
	rm -rf "$dir"
done
echo "$(wc -l <"$OUT/jobs" | tr -d ' ') mutants of ${#files[@]} files, $WORKERS workers" >&2

# Run: each worker takes every WORKERS-th job on its own copy of the tree.
run() {
	local w=$1 tree=$OUT/work/w$1
	cp -R "$SRC" "$tree"
	awk -v n="$WORKERS" -v w="$w" 'NR % n == w' "$OUT/jobs" | while read -r f m; do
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

cat "$OUT"/work/w*.results | sort -k3,3 -k4,4V >"$OUT/results"
{
	echo "wall: $((end - start))s"
	awk '{print $1}' "$OUT/results" | sort | uniq -c
	echo "lived by file:"
	awk '$1 == "lived" {print $3}' "$OUT/results" | sort | uniq -c | sort -rn
} | tee "$OUT/summary"
rm -rf "$OUT/work"
! grep -q '^lived ' "$OUT/results"
