package proc_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/procserver"
	"braid.services/proc/proctest"
)

// The local benchmarks run on a node of their own: a proctest node carries
// hooks, which a node without them does not pay for.

func BenchmarkLocalCall(b *testing.B) {
	a := lone(b, proc.Config{})
	e, _ := a.Spawn(echo)
	for b.Loop() {
		if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRemoteCall(b *testing.B) {
	c := proctest.New(b, "a", "b")
	a := c.Node("a")
	e, _ := c.Node("b").Spawn(echo)
	_, _ = e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}) // establish the link
	for b.Loop() {
		if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRemoteCallParallel(b *testing.B) {
	c := proctest.New(b, "a", "b")
	a := c.Node("a")
	e, _ := c.Node("b").Spawn(echo)
	_, _ = e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1})
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRemoteCallTCP is BenchmarkRemoteCall over loopback TCP, between
// nodes procserver serves, as a program's are.
func BenchmarkRemoteCallTCP(b *testing.B) {
	a, peer := overTCP(b, proc.Config{})
	e, _ := peer.Spawn(echo)
	_, _ = e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}) // establish the link
	for b.Loop() {
		if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkProcessCall is calls a process makes, which its snapshot shows:
// k at once, from k goroutines, while waiting others of its are in flight.
func BenchmarkProcessCall(b *testing.B) {
	for _, where := range places {
		for _, c := range []struct{ k, waiting int }{{1, 0}, {64, 0}, {1, 10_000}} {
			b.Run(fmt.Sprintf("%s/k=%d/waiting=%d", where, c.k, c.waiting), func(b *testing.B) {
				from, to := nodes(b, where, proc.Config{})
				warm(b, from, to)
				p := acting(b, from)
				e, err := to.Spawn(echo)
				if err != nil {
					b.Fatal(err)
				}
				waitOn(b, p, acting(b, from), c.waiting)
				b.ReportAllocs()
				b.ResetTimer()
				var callers sync.WaitGroup
				for i := range c.k {
					callers.Go(func() {
						for n := i; n < b.N; n += c.k {
							if _, err := e.Call[*testpb.Pong](b.Context(), p, &testpb.Ping{N: 1}); err != nil {
								b.Error(err)
								return
							}
						}
					})
				}
				callers.Wait()
				b.StopTimer()
			})
		}
	}
}

// acting is a process of n that a benchmark calls as.
func acting(b *testing.B, n *proc.Node) *proc.Process[*testpb.Ping] {
	out := make(chan *proc.Process[*testpb.Ping])
	if _, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		out <- p
		<-p.Context().Done()
		return nil
	}); err != nil {
		b.Fatal(err)
	}
	return <-out
}

// waitOn leaves k calls by p to silent, which answers none, in flight until
// the benchmark ends.
func waitOn(b *testing.B, p, silent *proc.Process[*testpb.Ping], k int) {
	var calls sync.WaitGroup
	b.Cleanup(calls.Wait)
	for range k {
		calls.Go(func() { _, _ = silent.Addr().Call[*testpb.Pong](b.Context(), p, &testpb.Ping{}) })
	}
	for {
		info, _ := p.Node().Process(p.PID())
		if int(info.CallsInFlight) == k {
			return
		}
		runtime.Gosched()
	}
}

// BenchmarkProcesses is a snapshot of every process of a node, 10,000 of
// them, each with calls calls in flight.
func BenchmarkProcesses(b *testing.B) {
	for _, calls := range []int{0, 1} {
		b.Run(fmt.Sprintf("calls=%d", calls), func(b *testing.B) {
			n := crowded(b, calls)
			b.ReportAllocs()
			for b.Loop() {
				if len(n.Processes()) != 10_000 {
					b.Fatal("a process is gone")
				}
			}
		})
	}
}

// BenchmarkAll is a range over the same.
func BenchmarkAll(b *testing.B) {
	for _, calls := range []int{0, 1} {
		b.Run(fmt.Sprintf("calls=%d", calls), func(b *testing.B) {
			n := crowded(b, calls)
			b.ReportAllocs()
			for b.Loop() {
				seen := 0
				for range n.All() {
					seen++
				}
				if seen != 10_000 {
					b.Fatal("a process is gone")
				}
			}
		})
	}
}

// BenchmarkMailboxes looks at the mailboxes of a node of n processes, each
// with items queued.
func BenchmarkMailboxes(b *testing.B) {
	for _, n := range []int{1000, 10_000, 100_000} {
		for _, items := range []int{0, 3} {
			b.Run(fmt.Sprintf("n=%d/items=%d", n, items), func(b *testing.B) {
				node := lone(b, proc.Config{})
				for range n {
					a, err := node.Spawn(func(p *proc.Process[*testpb.Ping]) error { <-p.Context().Done(); return nil }, proc.WithMailboxLimit(100))
					if err != nil {
						b.Fatal(err)
					}
					for range items {
						_ = a.Send(b.Context(), node, &testpb.Ping{})
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					if node.Mailboxes().Queued != n*items {
						b.Fatal("an item is gone")
					}
				}
			})
		}
	}
}

// crowded is a node of 10,000 processes, each with calls calls in flight.
func crowded(b *testing.B, calls int) *proc.Node {
	n := lone(b, proc.Config{})
	silent := acting(b, n)
	waitOn(b, silent, silent, calls)
	for range 9_999 {
		waitOn(b, acting(b, n), silent, calls)
	}
	return n
}

// overTCP is nodes a and b, configured by cfg, which procserver serves over
// loopback TCP, as a program's are.
func overTCP(b *testing.B, cfg proc.Config) (*proc.Node, *proc.Node) {
	lis := map[string]net.Listener{}
	addrs := proc.StaticResolver{}
	for _, name := range []string{"a", "b"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = l.Close() }) // for a Start that never ran
		lis[name], addrs[name] = l, l.Addr().String()
	}
	start := func(name string) *proc.Node {
		c := cfg
		c.Name, c.Admit, c.Resolver, c.DialOptions = name, proc.AdmitAll, addrs, procserver.Plaintext
		c.Logger = slog.New(slog.DiscardHandler)
		n, stop, err := procserver.Start(b.Context(), c, lis[name])
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = stop(context.Background()) })
		return n
	}
	return start("a"), start("b")
}

// nodes is where a benchmark sends from and to: one node, for "local", or
// two over loopback TCP, for "tcp".
func nodes(b *testing.B, where string, cfg proc.Config) (from, to *proc.Node) {
	if where == "tcp" {
		return overTCP(b, cfg)
	}
	n := lone(b, cfg)
	return n, n
}

// places are the two nodes sets a benchmark runs on.
var places = []string{"local", "tcp"}

// warm makes the link from from to to before a benchmark times anything.
func warm(b *testing.B, from, to *proc.Node) {
	e, err := to.Spawn(echo)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := e.Call[*testpb.Pong](b.Context(), from, &testpb.Ping{N: 1}); err != nil {
		b.Fatal(err)
	}
}

// benchSend measures sends until every one is received, so the number is
// end-to-end throughput, not the cost of enqueueing. It uses b.N rather than
// b.Loop on purpose: b.Loop stops the timer when the loop ends, before the
// wait for the receiver, which would time only the enqueue.
func benchSend(b *testing.B, from, to *proc.Node) {
	done := make(chan struct{})
	total := b.N
	addr, err := to.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
		for range total + 1 {
			if _, err := p.Receive(); err != nil {
				return err
			}
		}
		close(done)
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	msg := &testpb.Ping{}
	_ = addr.Send(b.Context(), from, msg) // establish the link before timing
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := addr.Send(b.Context(), from, msg); err != nil {
			b.Fatal(err)
		}
	}
	<-done
}

func BenchmarkLocalSend(b *testing.B) {
	a := lone(b, proc.Config{})
	benchSend(b, a, a)
}

func BenchmarkRemoteSend(b *testing.B) {
	c := proctest.New(b, "a", "b")
	benchSend(b, c.Node("a"), c.Node("b"))
}

// benchWindow measures a stream of msg, carrying md, whose sender stays at
// most w messages ahead of its receiver: the handoff when neither side runs
// away, which a flood, whose queue grows as long as its sender is ahead,
// does not show. The sender waits on a channel, as a program would. It
// uses b.N for the reason benchSend does.
func benchWindow[M proto.Message](b *testing.B, from, to *proc.Node, w int, msg M, md proc.Metadata) {
	window := make(chan struct{}, w)
	done := make(chan struct{})
	total := b.N
	addr, err := to.Spawn(func(p *proc.Process[M]) error {
		for range total + 1 {
			if _, err := p.Receive(); err != nil {
				return err
			}
			<-window
		}
		close(done)
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	if md != nil {
		ctx = proc.WithMetadata(ctx, md)
	}
	window <- struct{}{}
	_ = addr.Send(ctx, from, msg) // establish the link before timing
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		window <- struct{}{}
		if err := addr.Send(ctx, from, msg); err != nil {
			b.Fatal(err)
		}
	}
	<-done
}

func BenchmarkLocalSendWindow(b *testing.B) {
	for _, w := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			a := lone(b, proc.Config{})
			benchWindow(b, a, a, w, &testpb.Ping{}, nil)
		})
	}
}

func BenchmarkRemoteSendWindow(b *testing.B) {
	for _, w := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			c := proctest.New(b, "a", "b")
			benchWindow(b, c.Node("a"), c.Node("b"), w, &testpb.Ping{}, nil)
		})
	}
}

func BenchmarkSpawn(b *testing.B) {
	n := lone(b, proc.Config{})
	b.ReportAllocs()
	for b.Loop() {
		if _, err := n.Spawn(func(*proc.Process[*testpb.Ping]) error { return nil }); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkReceive measures taking messages from a mailbox that already holds
// them, with no sender racing the receiver: what a process that is behind
// pays per message. It uses b.N rather than b.Loop to leave each batch's
// sends untimed.
func BenchmarkReceive(b *testing.B) {
	const batch = 1000
	n := lone(b, proc.Config{})
	start, done := make(chan int), make(chan struct{})
	addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			select {
			case k := <-start:
				for range k {
					if _, err := p.Receive(); err != nil {
						return err
					}
				}
				done <- struct{}{}
			case <-p.Context().Done():
				return nil
			}
		}
	})
	if err != nil {
		b.Fatal(err)
	}
	msg := &testpb.Ping{}
	b.ReportAllocs()
	b.ResetTimer()
	for left := b.N; left > 0; left -= batch {
		b.StopTimer()
		k := min(batch, left)
		for range k {
			if err := addr.Send(b.Context(), n, msg); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		start <- k
		<-done
	}
}

// payload is a message the size of a typical event, and traceMD the trace
// context it carries: what a traced program sends.
var (
	payload = &testpb.Reserve{Id: strings.Repeat("x", 256)}
	traceMD = proc.Metadata{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
)

// tracing is what a tracer's hooks cost proc, doing none of the tracer's
// own work: each message builds what OnSend and OnReceive are given, and a
// Done to run once it is handled.
var tracing = proc.Hooks{
	OnSend:    func(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) { return md, noDone },
	OnReceive: func(_ proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) { return md, noDone },
}

func noDone(error) {}

// mirror answers each call with its request.
func mirror[M proto.Message](p *proc.Process[M]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		if m.IsCall() {
			_ = m.Reply(m.Body, nil)
		}
	}
}

// BenchmarkTraced is a traced program's traffic: events of 256 bytes, each
// carrying a trace context, between nodes whose hooks run for each message.
func BenchmarkTraced(b *testing.B) {
	cfg := proc.Config{Hooks: []proc.Hooks{tracing}}
	for _, where := range places {
		b.Run(where+"/call", func(b *testing.B) {
			from, to := nodes(b, where, cfg)
			addr, err := to.Spawn(mirror[*testpb.Reserve])
			if err != nil {
				b.Fatal(err)
			}
			ctx := proc.WithMetadata(b.Context(), traceMD)
			_, _ = addr.Call[*testpb.Reserve](ctx, from, payload) // establish the link
			b.ReportAllocs()
			for b.Loop() {
				if _, err := addr.Call[*testpb.Reserve](ctx, from, payload); err != nil {
					b.Fatal(err)
				}
			}
		})
		for _, w := range []int{16, 256} {
			b.Run(fmt.Sprintf("%s/send/w=%d", where, w), func(b *testing.B) {
				from, to := nodes(b, where, cfg)
				benchWindow(b, from, to, w, payload, traceMD)
			})
		}
	}
}

// BenchmarkFanIn has eight senders, each at most 16 messages ahead, send to
// one process: a server's load.
func BenchmarkFanIn(b *testing.B) {
	for _, where := range places {
		b.Run(where+"/k=8", func(b *testing.B) {
			from, to := nodes(b, where, proc.Config{})
			benchStreams(b, from, to, 8, 1, 16)
		})
	}
}

// BenchmarkPairs has k senders, each at most 16 messages ahead, send to a
// process each: on one node, many processes at once; between two, many
// streams sharing one link.
func BenchmarkPairs(b *testing.B) {
	for _, where := range places {
		for _, k := range []int{8, 64} {
			b.Run(fmt.Sprintf("%s/k=%d", where, k), func(b *testing.B) {
				from, to := nodes(b, where, proc.Config{})
				benchStreams(b, from, to, k, k, 16)
			})
		}
	}
}

// benchStreams measures b.N messages sent by k goroutines from from, sender
// i to receiver i%r of r on to, each sender at most w messages ahead of its
// receiver: ns/op is the time a message takes to the cluster, not to one
// sender. It uses b.N for the reason benchSend does.
func benchStreams(b *testing.B, from, to *proc.Node, k, r, w int) {
	warm(b, from, to)
	counts := make([]int, k) // what sender i sends
	for i := range k {
		counts[i] = b.N / k
		if i < b.N%k {
			counts[i]++
		}
	}
	windows := make([]chan struct{}, k)
	for i := range windows {
		windows[i] = make(chan struct{}, w)
	}
	var received sync.WaitGroup
	addrs := make([]proc.Addr[*testpb.Ping], r)
	for j := range r {
		total := 0 // what receiver j receives
		for i := j; i < k; i += r {
			total += counts[i]
		}
		received.Add(1)
		a, err := to.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			defer received.Done()
			for range total {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				<-windows[m.Body.N]
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		addrs[j] = a
	}
	b.ReportAllocs()
	b.ResetTimer()
	var senders sync.WaitGroup
	for i := range k {
		senders.Go(func() {
			msg, to := &testpb.Ping{N: int64(i)}, addrs[i%r]
			for range counts[i] {
				windows[i] <- struct{}{}
				if err := to.Send(b.Context(), from, msg); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	senders.Wait()
	if b.Failed() {
		return // a receiver short of a failed sender's messages ends as its node stops
	}
	received.Wait()
}

// BenchmarkLatency sends a burst of messages every 100µs, below what either
// place can carry, and reports how long a message takes from its Send to
// its Receive: the median, and the 99th and 99.9th percentiles. ns/op is
// the pace, not a cost.
func BenchmarkLatency(b *testing.B) {
	for _, where := range places {
		for _, burst := range []int{1, 16, 256} {
			b.Run(fmt.Sprintf("%s/burst=%d", where, burst), func(b *testing.B) {
				from, to := nodes(b, where, proc.Config{})
				benchLatency(b, from, to, burst)
			})
		}
	}
}

// benchLatency is BenchmarkLatency's run of b.N messages in bursts of
// burst. Each message carries when it was sent, on the monotonic clock both
// nodes share. It uses b.N for the reason benchSend does.
func benchLatency(b *testing.B, from, to *proc.Node, burst int) {
	const every = 100 * time.Microsecond
	warm(b, from, to)
	base := time.Now()
	took := make([]int64, b.N)
	done := make(chan struct{})
	addr, err := to.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		defer close(done)
		for i := range took {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			took[i] = int64(time.Since(base)) - m.Body.N
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	next := time.Now()
	for sent := 0; sent < b.N; {
		for range min(burst, b.N-sent) {
			if err := addr.Send(b.Context(), from, &testpb.Ping{N: int64(time.Since(base))}); err != nil {
				b.Fatal(err)
			}
			sent++
		}
		next = next.Add(every)
		if d := time.Until(next); d > 0 {
			time.Sleep(d)
		}
	}
	<-done
	b.StopTimer()
	slices.Sort(took)
	for _, q := range []struct {
		unit    string
		per1000 int
	}{{"p50-ns", 500}, {"p99-ns", 990}, {"p99.9-ns", 999}} {
		b.ReportMetric(float64(took[min(len(took)-1, len(took)*q.per1000/1000)]), q.unit)
	}
}
