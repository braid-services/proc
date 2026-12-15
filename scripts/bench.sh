#!/bin/sh
# Compares the package's benchmarks at two revisions, under the host's OS
# and under Linux in a container on the same machine, and prints
# benchstat's comparison for each:
#
#	scripts/bench.sh OLD NEW [REGEXP [ROUNDS [BENCHTIME]]]
#
# OLD and NEW are git revisions, NEW "." for the working tree. Each round
# reverses the order of the builds, so that whatever else the
# machine does weighs on both; ROUNDS defaults to 6, BENCHTIME to 500ms.
# The Linux builds are cross-compiled for the host's architecture and run
# in $BENCH_IMAGE (golang:1.27 by default) with docker; without docker,
# only the host runs. Set GOMAXPROCS to fix the CPU count and BENCH_OUT
# to a new directory to keep the raw output. Run it on a quiet machine.
set -eu
old=$1 new=$2 bench=${3:-.} rounds=${4:-6} benchtime=${5:-500ms}
image=${BENCH_IMAGE:-golang:1.27}
dir=$(mktemp -d)
out=${BENCH_OUT:-$dir}
container=
cleanup() {
	status=$?
	if [ -n "$container" ]; then docker rm -f "$container" >/dev/null; fi
	if [ "$status" -ne 0 ]; then
		echo "benchmark failed; output in $out" >&2
		if [ "$out" = "$dir" ]; then return; fi
	fi
	rm -rf "$dir"
}
trap cleanup EXIT
if [ "$out" != "$dir" ]; then mkdir "$out"; fi
test "$rounds" -gt 0
linux=
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
	linux=1
fi

build() { # build REV NAME
	src=$dir/src-$2
	if [ "$1" = . ]; then
		src=$(pwd)
	else
		mkdir "$src"
		git archive "$1" | tar -x -C "$src"
	fi
	(cd "$src" && go test -c -o "$dir/$2-host.test" .)
	if [ -n "$linux" ]; then
		(cd "$src" && GOOS=linux CGO_ENABLED=0 go test -c -o "$dir/$2-linux.test" .)
	fi
}
build "$old" old
build "$new" new

run() {
	name=$1
	set -- '-test.run=^$' "-test.bench=$bench" "-test.benchtime=$benchtime" -test.benchmem -test.count=1
	"$dir/$name-host.test" "$@" >>"$out/$name-host.txt"
	if [ -n "$linux" ]; then
		# The Docker VM need not share the host's temporary directory.
		container=$(docker create --network=none -e GOMAXPROCS "$image" /proc.test "$@")
		docker cp "$dir/$name-linux.test" "$container:/proc.test"
		docker start -a "$container" >>"$out/$name-linux.txt"
		test "$(docker inspect -f '{{.State.ExitCode}}' "$container")" = 0
		docker rm "$container" >/dev/null
		container=
	fi
}

for i in $(seq "$rounds"); do
	echo "round $i of $rounds (GOMAXPROCS=${GOMAXPROCS:-auto})" >&2
	if [ $((i % 2)) -eq 1 ]; then
		run old
		run new
	else
		run new
		run old
	fi
done

benchstat() { go run golang.org/x/perf/cmd/benchstat@v0.0.0-20261209194708-331cfee220ce "$@"; }
echo "## $(uname -s), $old against $new"
benchstat "old=$out/old-host.txt" "new=$out/new-host.txt"
if [ -n "$linux" ]; then
	echo "## Linux in $image, $old against $new"
	benchstat "old=$out/old-linux.txt" "new=$out/new-linux.txt"
fi
