# A Linux baseline for proc

[Samples](benchmarks/linux-arm64.txt) from [f66b28c](https://github.com/braid-services/proc/tree/f66b28c82687db3161bb543d6cff0d35a5421eb2),
15 December 2026. Go 1.27.3, Linux arm64 in a Colima VM (10 vCPUs,
12 GB) on an Apple M3 Pro. The binary ran in one container with
`GOMAXPROCS=8` unless noted. TCP means loopback in that container,
not a network between hosts. No race instrumentation.

## Run it

On Linux, in a checkout of the revision above:

```sh
export CGO_ENABLED=0 GOMAXPROCS=8
go test -c -o proc.test .
scripts/workloads.sh > samples.txt
./proc.test -test.run='^$' -test.bench='^BenchmarkPairs$/^tcp$/^total=128$' \
  -test.benchtime=300ms -test.cpu=1,2,4,8 -test.count=5 -test.benchmem > scaling.txt
```

The manual **Performance** workflow runs the first suite on a GitHub
runner. Compare revisions on the same machine, not against this VM.
See [how speed is judged](DESIGN.md#how-speed-is-judged).

Each number below is the median of five measurements of the same binary.
A median p99 is the middle of five within-run p99s, not a percentile of
pooled samples. CPU is user plus system for the entire process, including
the driver, both ends of a connection and GC. Parallel work can use more
CPU time than elapsed time. The unit of work depends on the benchmark.

## Where the time goes

- A local call took 731 ns (range 677–746); a TCP call took 28.4 µs
  (27.9–30.4). These wait for each reply. In contrast, the 120 ns for
  a local send with a window of 16 is the pace of a stream, drain included.
- Scheduling one TCP send every 6.25 µs did not space them that way.
  The median gap was 376 ns: the sender caught up in bunches. 72% started
  at least one period late. The p99 from send to receive was 734 µs;
  from the scheduled time, 1.77 ms. The latter includes the driver.
- With a 256-byte string and a TCP window of 16, plain delivery allocated
  862 B in four allocations. No-op hooks alone took 864 B in four.
  One `traceparent` alone took 1,679 B in eleven; both took 1,686 B in
  eleven. This measures propagation, not a tracing exporter.

The CPU sweep shares one TCP link and holds the **total** window at 128.
Eight pairs can each run 16 messages ahead; 64 pairs can run two ahead.

| GOMAXPROCS | 8 pairs, ns/message | CPU ns/message | 64 pairs, ns/message | CPU ns/message |
|---:|---:|---:|---:|---:|
| 1 | 658 | 657 | 1,242 | 1,225 |
| 2 | 508 | 842 | 931 | 1,673 |
| 4 | 584 | 1,200 | 704 | 2,249 |
| 8 | 713 | 1,674 | 1,267 | 3,951 |

The fastest setting was not the cheapest. Even a repeat can move a lot:
at eight CPUs and eight pairs, the first suite took 893–1,454 ns/message,
the separate sweep 704–746. Do not pool the two or infer a change from
two sequential runs. Alternate builds and check the result again.

## A call behind bulk work

One process sends 256 messages with a 1 KiB string to a process that
hashes each one. Another calls an echo on the same destination node.
Each of 1,000 cycles waits for the reply and all the bulk work. The
window uses an in-memory acknowledgement channel, not another RPC.

| Caller | Call p50 | Call p99 | Whole cycle, mean |
|---|---:|---:|---:|
| No bulk work | 12 µs | 285 µs | 27 µs |
| Same link | 832 µs | 2,965 µs | 1,263 µs |
| Another node's link | 309 µs | 2,036 µs | 1,266 µs |
| Same link, bulk window 16 | 74 µs | 478 µs | 1,247 µs |

The call starts **after** the last send. Pacing moves work ahead of that
point. A shorter call does not mean the cycle finished earlier or that
the same policy would help a call arriving at a fixed time.

## A bounded receiver

One local process takes 256-byte jobs, each hashed four times. Batches
of 64 are scheduled together. A mailbox of 1,024 refuses excess offers.
Every offer is accounted for; latency covers only completed jobs, from
the scheduled batch time. The driver can fall behind its target.

| Target/s | Offered/s | Completed/s | Refused | p99 |
|---:|---:|---:|---:|---:|
| 100,000 | 99,992 | 99,940 | 0% | 1.57 ms |
| 500,000 | 499,835 | 499,298 | 0.006% | 1.53 ms |
| 1,000,000 | 999,939 | 989,884 | 1.01% | 1.27 ms |
| 2,000,000 | 1,999,466 | 1,948,258 | 2.53% | 1.29 ms |
| 4,000,000 | 3,999,456 | 2,210,508 | 44.69% | 1.73 ms |

At the last step, doubling offered work bought only 13% more completions.
`ns/op` and `cpu-ns/op` here are per **offer**, not per success.

## Two costs that outlast the send

- **BurstRecovery.** Pause a receiver, enqueue the same immutable message
  100,000 times, drain, check for empty and confirm a follow-up call.
  After two GCs with the process still running, live heap was up
  11,182,960 B for one burst and 22,365,040 B for ten. The latter is
  the final change, not a per-burst figure. The two mailbox buffers
  alternate. Heap and scannable bytes are process-wide deltas, not RSS.
- **PeerFailure.** With an unrelated local caller running, median
  `Disconnect` time rose from 57 µs with no extra processes to 276 µs
  with 1,000, 1.06 ms with 10,000 and 9.01 ms with 100,000. These are
  idle processes without watches. The node scans them for relationships
  with the lost peer. The disconnect timer excludes reconnection; the
  whole iteration includes it. Each sample has only 30 disconnects.

## Trimming at the end of a burst

A separate [paired run](benchmarks/trim-linux-arm64.txt) uses the code
in this revision, not f66b28c, on the same VM. Both cases reuse the
buffers across the entire run. Only `BenchmarkTrimMailbox` asks the
process to call `TrimMailbox` once, after its final follow-up reply.
The receiver stays alive. Median change in live Go heap after two GCs:

| Bursts of 100,000 | Keep buffers | Trim once |
|---:|---:|---:|
| 1 | 11,183,168 B | 976 B |
| 10 | 22,365,472 B | 1,312 B |

The small residual includes the rest of the test process. `trim-ns`
includes signalling the receiver and waiting for confirmation; it is
outside the burst timer. The next send must grow a buffer again. Trim
after a known exceptional load, not on every empty receive: automatic
discard and reuse experiments either raised flood costs or made recurring
bursts allocate more. Neither sending nor receiving checks for trimming.

```sh
export CGO_ENABLED=0 GOMAXPROCS=8
go test -c -o proc.test .
for n in 1 10; do
  ./proc.test -test.run='^$' -test.bench='^Benchmark(BurstRecovery|TrimMailbox)$' \
    -test.benchtime="${n}x" -test.benchmem -test.count=5
done
```
