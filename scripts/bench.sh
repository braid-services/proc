#!/bin/sh
# Compares the package's benchmarks at two revisions, under the host's OS
# and under Linux in a container on the same machine, and prints
# benchstat's comparison for each:
#
#	scripts/bench.sh OLD NEW [REGEXP [ROUNDS [BENCHTIME]]]
#
# OLD and NEW are git revisions, NEW "." for the working tree. Each round
# runs the two builds one after the other, so that whatever else the
# machine does weighs on both; ROUNDS defaults to 6, BENCHTIME to 500ms.
# The Linux builds are cross-compiled for the host's architecture and run
# in $BENCH_IMAGE (golang:1.27 by default) with docker; without docker,
# only the host runs. Run it on a quiet machine.
set -eu
old=$1 new=$2 bench=${3:-.} rounds=${4:-6} benchtime=${5:-500ms}
image=${BENCH_IMAGE:-golang:1.27}
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

build() { # build REV NAME
	src=$dir/src-$2
	if [ "$1" = . ]; then
		src=$(pwd)
	else
		mkdir "$src"
		git archive "$1" | tar -x -C "$src"
	fi
	(cd "$src" && go test -c -o "$dir/$2-host.test" . &&
		GOOS=linux go test -c -o "$dir/$2-linux.test" .)
}
build "$old" old
build "$new" new

linux=
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
	linux=1
fi
flags="-test.run=^\$ -test.bench=$bench -test.benchtime=$benchtime -test.benchmem -test.count=1"
for i in $(seq "$rounds"); do
	echo "round $i of $rounds" >&2
	for b in old new; do
		# shellcheck disable=SC2086 # flags are words
		"$dir/$b-host.test" $flags >>"$dir/$b-host.txt" 2>/dev/null
		if [ -n "$linux" ]; then
			# shellcheck disable=SC2086
			docker run --rm -v "$dir:/b" "$image" "/b/$b-linux.test" $flags >>"$dir/$b-linux.txt" 2>/dev/null
		fi
	done
done

benchstat() { go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261209194708-331cfee220ce "$@"; }
echo "## $(uname -s), $old against $new"
benchstat "old=$dir/old-host.txt" "new=$dir/new-host.txt"
if [ -n "$linux" ]; then
	echo "## Linux in $image, $old against $new"
	benchstat "old=$dir/old-linux.txt" "new=$dir/new-linux.txt"
fi
