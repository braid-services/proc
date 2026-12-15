#!/bin/sh
# Run a binary built with go test -c .; keep output for benchstat.
set -eu
bin=${1:-./proc.test}
bench() {
	echo "filter: $1"
	echo "benchtime: $2"
	"$bin" '-test.run=^$' "-test.bench=$1" "-test.benchtime=$2" -test.benchmem -test.count=5 -test.timeout=10m
}

bench '^Benchmark(LocalCall|RemoteCallTCP|LocalSendWindow|Latency|FanIn|Pairs)$' 300ms
bench '^BenchmarkTraced$/^tcp$/^send$/^w=16$' 300ms
bench '^BenchmarkMixedTraffic$' 1000x
bench '^BenchmarkLoadCurve$' 500ms
bench '^Benchmark(BurstRecovery|TrimMailbox)$' 1x
bench '^Benchmark(BurstRecovery|TrimMailbox)$' 10x
bench '^BenchmarkPeerFailure$' 30x
