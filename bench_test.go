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

// measure excludes setup and charges the receiver's work to the sender.
func measure(b *testing.B) func() {
	b.ReportAllocs()
	b.ResetTimer()
	start := processCPU(b)
	return func() {
		cpu := processCPU(b) - start
		b.StopTimer()
		if cpu > 0 {
			b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
		}
	}
}

// A proctest node carries hooks, which a plain node does not pay for.
func BenchmarkLocalCall(b *testing.B) {
	a := lone(b, proc.Config{})
	benchCall(b, a, a)
}

func BenchmarkRemoteCall(b *testing.B) {
	c := proctest.New(b, "a", "b")
	benchCall(b, c.Node("a"), c.Node("b"))
}

func BenchmarkRemoteCallTCP(b *testing.B) {
	a, peer := overTCP(b, proc.Config{})
	benchCall(b, a, peer)
}

func benchCall(b *testing.B, from, to *proc.Node) {
	e := warm(b, from, to)
	defer measure(b)()
	for b.Loop() {
		if _, err := e.Call[*testpb.Pong](b.Context(), from, &testpb.Ping{N: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRemoteCallParallel(b *testing.B) {
	c := proctest.New(b, "a", "b")
	a := c.Node("a")
	e := warm(b, a, c.Node("b"))
	defer measure(b)()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkProcessCall is calls a process makes, which its snapshot shows:
// k at once, from k goroutines, while waiting others of its are in flight.
func BenchmarkProcessCall(b *testing.B) {
	for _, where := range places {
		for _, c := range []struct{ k, waiting int }{{1, 0}, {64, 0}, {1, 10_000}} {
			b.Run(fmt.Sprintf("%s/k=%d/waiting=%d", where, c.k, c.waiting), func(b *testing.B) {
				from, to := nodes(b, where, proc.Config{})
				e := warm(b, from, to)
				p := acting(b, from)
				waitOn(b, p, acting(b, from), c.waiting)
				defer measure(b)()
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
		calls.Go(func() {
			_, err := silent.Addr().Call[*testpb.Pong](b.Context(), p, &testpb.Ping{})
			if b.Context().Err() == nil {
				b.Errorf("silent call returned early: %v", err)
			}
		})
	}
	for {
		info, ok := p.Node().Process(p.PID())
		if !ok || b.Failed() {
			b.Fatal("caller lost while starting calls")
		}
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
						if err := a.Send(b.Context(), node, &testpb.Ping{}); err != nil {
							b.Fatal(err)
						}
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
	pair := tcpNodes(b, cfg, "a", "b")
	return pair[0], pair[1]
}

func tcpNodes(b *testing.B, cfg proc.Config, names ...string) []*proc.Node {
	lis := map[string]net.Listener{}
	addrs := proc.StaticResolver{}
	for _, name := range names {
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
	nodes := make([]*proc.Node, len(names))
	for i, name := range names {
		nodes[i] = start(name)
	}
	return nodes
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
func warm(b *testing.B, from, to *proc.Node) proc.Addr[*testpb.Ping] {
	e, err := to.Spawn(echo)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := e.Call[*testpb.Pong](b.Context(), from, &testpb.Ping{N: 1}); err != nil {
		b.Fatal(err)
	}
	return e
}

// sink confirms a warm-up delivery, then consumes exactly b.N messages.
// A nil window lets the sender run ahead without bound.
func sink[M proto.Message](b *testing.B, ctx context.Context, from, to *proc.Node, msg M, window <-chan struct{}) (proc.Addr[M], <-chan error) {
	receipt := make(chan error, 2)
	total := b.N
	addr, err := to.Spawn(func(p *proc.Process[M]) error {
		_, err := p.Receive()
		receipt <- err
		if err != nil {
			return err
		}
		for range total {
			if _, err := p.Receive(); err != nil {
				receipt <- err
				return err
			}
			if window != nil {
				<-window
			}
		}
		receipt <- nil
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	if err := addr.Send(ctx, from, msg); err != nil {
		b.Fatal(err)
	}
	select {
	case err := <-receipt:
		if err != nil {
			b.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		b.Fatal("warm-up message did not arrive")
	}
	return addr, receipt
}

// Use b.N rather than b.Loop: time the drain as well as the sends.
func benchSend(b *testing.B, from, to *proc.Node) {
	msg := &testpb.Ping{}
	addr, done := sink(b, b.Context(), from, to, msg, nil)
	defer measure(b)()
	for range b.N {
		if err := addr.Send(b.Context(), from, msg); err != nil {
			b.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		b.Fatal(err)
	}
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
	ctx := b.Context()
	if md != nil {
		ctx = proc.WithMetadata(ctx, md)
	}
	addr, done := sink(b, ctx, from, to, msg, window)
	defer measure(b)()
	for range b.N {
		window <- struct{}{}
		if err := addr.Send(ctx, from, msg); err != nil {
			b.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		b.Fatal(err)
	}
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

// BenchmarkTraced holds the 256-byte payload fixed while varying the
// trace context and the hooks independently.
func BenchmarkTraced(b *testing.B) {
	for _, where := range places {
		for _, c := range []struct {
			name  string
			hooks []proc.Hooks
			md    proc.Metadata
		}{
			{"plain", nil, nil},
			{"hooks", []proc.Hooks{tracing}, nil},
			{"metadata", nil, traceMD},
			{"both", []proc.Hooks{tracing}, traceMD},
		} {
			cfg := proc.Config{Hooks: c.hooks}
			b.Run(where+"/call/"+c.name, func(b *testing.B) {
				from, to := nodes(b, where, cfg)
				addr, err := to.Spawn(mirror[*testpb.Reserve])
				if err != nil {
					b.Fatal(err)
				}
				ctx := b.Context()
				if c.md != nil {
					ctx = proc.WithMetadata(ctx, c.md)
				}
				if _, err := addr.Call[*testpb.Reserve](ctx, from, payload); err != nil {
					b.Fatal(err)
				}
				defer measure(b)()
				for b.Loop() {
					if _, err := addr.Call[*testpb.Reserve](ctx, from, payload); err != nil {
						b.Fatal(err)
					}
				}
			})
			for _, w := range []int{16, 256} {
				b.Run(fmt.Sprintf("%s/send/w=%d/%s", where, w, c.name), func(b *testing.B) {
					from, to := nodes(b, where, cfg)
					benchWindow(b, from, to, w, payload, c.md)
				})
			}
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

// BenchmarkPairs keeps the aggregate window fixed across sender counts.
func BenchmarkPairs(b *testing.B) {
	for _, where := range places {
		for _, total := range []int{128, 1024} {
			for _, k := range []int{8, 64} {
				b.Run(fmt.Sprintf("%s/total=%d/k=%d", where, total, k), func(b *testing.B) {
					from, to := nodes(b, where, proc.Config{})
					benchStreams(b, from, to, k, k, total/k)
				})
			}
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
					b.Error(err)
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
	defer measure(b)()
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

// BenchmarkLatency holds the offered rate fixed as burst size changes.
// ns/op is the achieved pace including drain, not a latency.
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

// Both nodes share the monotonic clock. Derive the scheduled time from
// message order so only the actual send time travels on the wire.
func benchLatency(b *testing.B, from, to *proc.Node, burst int) {
	const rate = 160_000
	period := time.Second * time.Duration(burst) / rate
	warm(b, from, to)
	base := time.Now()
	sent, received := make([]int64, b.N), make([]int64, b.N)
	done := make(chan error, 1)
	addr, err := to.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for i := range received {
			m, err := p.Receive()
			if err != nil {
				done <- err
				return err
			}
			received[i], sent[i] = int64(time.Since(base)), m.Body.N
		}
		done <- nil
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	stop := measure(b)
	start := time.Now()
	for first := 0; first < b.N; first += burst {
		time.Sleep(time.Until(start.Add(time.Duration(first/burst) * period)))
		for range min(burst, b.N-first) {
			if err := addr.Send(b.Context(), from, &testpb.Ping{N: int64(time.Since(base))}); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := <-done; err != nil {
		b.Fatal(err)
	}
	stop()

	lag := make([]int64, 0, (b.N-1)/burst+1)
	var gaps []int64
	late := 0
	for i := 0; i < b.N; i += burst {
		due := int64(start.Sub(base)) + int64(i/burst)*int64(period)
		if i+burst < b.N {
			gaps = append(gaps, sent[i+burst]-sent[i])
		}
		lag = append(lag, sent[i]-due)
		if sent[i]-due >= int64(period) {
			late++
		}
		for j := i; j < min(i+burst, b.N); j++ {
			sent[j] = received[j] - sent[j]
			received[j] -= due
		}
	}
	b.ReportMetric(100*float64(late)/float64(len(lag)), "late-%")
	percentiles(b, "gap", gaps)
	percentiles(b, "lag", lag)
	percentiles(b, "send", sent)
	percentiles(b, "scheduled", received)
}

// Nearest rank. Do not report the far tail from a handful of samples.
func percentiles(b *testing.B, name string, ns []int64) {
	if len(ns) == 0 {
		return
	}
	slices.Sort(ns)
	b.ReportMetric(float64(ns[(len(ns)-1)/2]), name+"-p50-ns")
	b.ReportMetric(float64(ns[len(ns)-1-len(ns)/100]), name+"-p99-ns")
	if len(ns) >= 100_000 {
		b.ReportMetric(float64(ns[len(ns)-1-len(ns)/1000]), name+"-p99.9-ns")
	}
}
