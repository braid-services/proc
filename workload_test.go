package proc_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
)

// BenchmarkMixedTraffic times a call just after a different process on A
// sends 256 KiB to B. A caller on C shares the machine but not A's link.
func BenchmarkMixedTraffic(b *testing.B) {
	for _, c := range []struct {
		name           string
		caller, window int
	}{
		{"idle", 0, 0},
		{"shared", 0, 256},
		{"separate", 2, 256},
		{"paced", 0, 16},
	} {
		b.Run(c.name, func(b *testing.B) {
			nodes := tcpNodes(b, proc.Config{}, "a", "b", "c")
			src, dst := nodes[0], nodes[1]
			e := warm(b, nodes[c.caller], dst)
			sender, caller := acting(b, src), acting(b, nodes[c.caller])
			ack := make(chan struct{}, 256)
			bulk, err := dst.Spawn(func(p *proc.Process[*testpb.Reserve]) error {
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					runtime.KeepAlive(sha256.Sum256([]byte(m.Body.Id)))
					ack <- struct{}{}
				}
			}, proc.WithMailboxLimit(256))
			if err != nil {
				b.Fatal(err)
			}
			msg := &testpb.Reserve{Id: strings.Repeat("x", 1024)}
			if err := bulk.Send(b.Context(), sender, msg); err != nil {
				b.Fatal(err)
			}
			select {
			case <-ack:
			case <-time.After(5 * time.Second):
				b.Fatal("bulk warm-up did not arrive")
			}
			count := 0
			if c.window > 0 {
				count = 256
				b.SetBytes(256 << 10)
			}
			rtt := make([]int64, b.N)
			stop := measure(b)
			for i := range rtt {
				for j := range count {
					if j >= c.window {
						<-ack
					}
					if err := bulk.Send(b.Context(), sender, msg); err != nil {
						b.Fatal(err)
					}
				}
				start := time.Now()
				if _, err := e.Call[*testpb.Pong](b.Context(), caller, &testpb.Ping{N: 1}); err != nil {
					b.Fatal(err)
				}
				rtt[i] = int64(time.Since(start))
				for range c.window {
					<-ack
				}
			}
			stop()
			percentiles(b, "call", rtt)
		})
	}
}

// BenchmarkBurstRecovery pauses a consumer for each burst, then drains
// its mailbox. Use -benchtime=1x for one burst and e.g. 10x for ten.
func BenchmarkBurstRecovery(b *testing.B) { burstRecovery(b, false) }

// BenchmarkTrimMailbox releases the buffers once, after the last burst.
// trim-ns includes the round trip to the process, outside the burst timer.
func BenchmarkTrimMailbox(b *testing.B) { burstRecovery(b, true) }

func burstRecovery(b *testing.B, trim bool) {
	for _, size := range []int{256, 100_000} {
		b.Run(fmt.Sprintf("items=%d", size), func(b *testing.B) {
			n := lone(b, proc.Config{})
			start, drained := make(chan struct{}), make(chan error, 1)
			trimNow := make(chan struct{})
			dst, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				for {
					select {
					case <-p.Context().Done():
						return nil
					case <-trimNow:
						if !p.TrimMailbox() {
							drained <- errors.New("mailbox not empty after drain")
							return nil
						}
						drained <- nil
						continue
					case <-start:
					}
					for range size {
						if _, err := p.Receive(); err != nil {
							drained <- err
							return err
						}
					}
					if _, err := p.ReceiveTimeout(0); err != context.DeadlineExceeded {
						drained <- fmt.Errorf("empty mailbox: %v", err)
						return err
					}
					drained <- nil
					m, err := p.Receive()
					if err != nil {
						return err
					}
					if err := m.Reply(m.Body, nil); err != nil {
						return err
					}
				}
			})
			if err != nil {
				b.Fatal(err)
			}
			msg := &testpb.Ping{}
			before, scan := heapBytes()
			var drain, follow time.Duration
			stop := measure(b)
			for b.Loop() {
				for range size {
					if err := dst.Send(b.Context(), n, msg); err != nil {
						b.Fatal(err)
					}
				}
				t := time.Now()
				start <- struct{}{}
				if err := <-drained; err != nil {
					b.Fatal(err)
				}
				drain += time.Since(t)
				t = time.Now()
				if _, err := dst.Call[*testpb.Ping](b.Context(), n, msg); err != nil {
					b.Fatal(err)
				}
				follow += time.Since(t)
			}
			stop()
			b.ReportMetric(float64(follow)/float64(b.N), "followup-ns/op")
			b.ReportMetric(float64(drain)/float64(b.N), "drain-ns/op")
			if info, ok := n.Process(dst.PID()); !ok || info.Mailbox.Depth != 0 || info.Mailbox.Peak != size {
				b.Fatalf("after drain: %+v", info.Mailbox)
			}
			if trim {
				t := time.Now()
				trimNow <- struct{}{}
				if err := <-drained; err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(time.Since(t)), "trim-ns")
			}
			after, scanned := heapBytes()
			b.ReportMetric(float64(after-before), "live-delta-B")
			b.ReportMetric(float64(scanned-scan), "scan-delta-B")
		})
	}
}

func heapBytes() (live, scan int64) {
	runtime.GC()
	runtime.GC()
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/gc/scan/heap:bytes"}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64()), int64(s[1].Value.Uint64())
}

// BenchmarkLoadCurve offers 256-byte jobs to one local process. The
// handler hashes each job four times. Every offer must finish or be refused.
// A batch of 64 shares one scheduled arrival.
func BenchmarkLoadCurve(b *testing.B) {
	for _, rate := range []int{100_000, 500_000, 1_000_000, 2_000_000, 4_000_000} {
		b.Run(fmt.Sprintf("rate=%d", rate), func(b *testing.B) {
			n := lone(b, proc.Config{})
			from := acting(b, n)
			period := time.Second / time.Duration(rate)
			times := make([]int64, 0, b.N)
			var start time.Time
			var finished sync.WaitGroup
			finished.Add(b.N)
			dst, err := n.Spawn(func(p *proc.Process[*wrapperspb.BytesValue]) error {
				for {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					data := m.Body.Value
					i := binary.LittleEndian.Uint64(data)
					sum := sha256.Sum256(data)
					for range 3 {
						sum = sha256.Sum256(sum[:])
					}
					runtime.KeepAlive(sum)
					times = append(times, int64(time.Since(start)-time.Duration(i/64*64)*period))
					finished.Done()
				}
			}, proc.WithMailboxLimit(1024))
			if err != nil {
				b.Fatal(err)
			}
			stop := measure(b)
			start = time.Now()
			for i := range b.N {
				if i%64 == 0 {
					time.Sleep(time.Until(start.Add(time.Duration(i) * period)))
				}
				data := make([]byte, 256)
				binary.LittleEndian.PutUint64(data, uint64(i))
				if err := dst.Send(b.Context(), from, wrapperspb.Bytes(data)); err != nil {
					b.Fatal(err)
				}
			}
			offered := time.Since(start)
			rejected := int(n.Info().DeadLetters)
			finished.Add(-rejected) // local dead letters are synchronous
			finished.Wait()
			stop()
			info, ok := n.Process(dst.PID())
			if !ok || len(times)+rejected != b.N || info.Mailbox.Depth != 0 {
				b.Fatalf("handled %d, rejected %d, queued %d", len(times), rejected, info.Mailbox.Depth)
			}
			b.ReportMetric(float64(b.N)/offered.Seconds(), "offered/s")
			b.ReportMetric(float64(len(times))/b.Elapsed().Seconds(), "completed/s")
			b.ReportMetric(100*float64(rejected)/float64(b.N), "rejected-%")
			b.ReportMetric(float64(info.Mailbox.Peak), "peak-items")
			percentiles(b, "scheduled", times)
		})
	}
}

// BenchmarkPeerFailure reconnects for every trial. Only disconnect-*
// isolates Disconnect itself. Local calls run throughout on the same node.
func BenchmarkPeerFailure(b *testing.B) {
	for _, idle := range []int{0, 1000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("idle=%d", idle), func(b *testing.B) {
			a, peer := overTCP(b, proc.Config{DialBackoff: -1})
			for range idle {
				acting(b, a)
			}
			remote, local := warm(b, a, peer), warm(b, a, a)
			ctx, cancel := context.WithCancel(b.Context())
			done := make(chan error, 1)
			var calls atomic.Int64
			go func() {
				for ctx.Err() == nil {
					if _, err := local.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
						done <- err
						return
					}
					calls.Add(1)
				}
				done <- nil
			}()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					b.Error(err)
				}
			}()
			drop := make([]int64, b.N)
			stop := measure(b)
			var during time.Duration
			var completed int64
			for i := range drop {
				if _, err := remote.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
					b.Fatal(err)
				}
				before := calls.Load()
				t := time.Now()
				if !a.Disconnect("b") {
					b.Fatal("no link to disconnect")
				}
				d := time.Since(t)
				completed += calls.Load() - before
				during += d
				drop[i] = int64(d)
				peer.Disconnect("a")
			}
			stop()
			b.ReportMetric(float64(completed)/during.Seconds(), "local-calls/s")
			percentiles(b, "disconnect", drop)
		})
	}
}
