package proc_test

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"testing"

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
		cfg := proc.Config{Name: name, Admit: proc.AdmitAll, Resolver: addrs, DialOptions: procserver.Plaintext,
			Logger: slog.New(slog.DiscardHandler)}
		n, stop, err := procserver.Start(b.Context(), cfg, lis[name])
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = stop(context.Background()) })
		return n
	}
	a := start("a")
	e, _ := start("b").Spawn(echo)
	_, _ = e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}) // establish the link
	for b.Loop() {
		if _, err := e.Call[*testpb.Pong](b.Context(), a, &testpb.Ping{N: 1}); err != nil {
			b.Fatal(err)
		}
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

// benchWindow measures a stream whose sender stays at most w messages ahead
// of its receiver: the handoff when neither side runs away, which a flood,
// whose queue grows as long as its sender is ahead, does not show. The
// sender waits on a channel, as a program would. It uses b.N for the
// reason benchSend does.
func benchWindow(b *testing.B, from, to *proc.Node, w int) {
	window := make(chan struct{}, w)
	done := make(chan struct{})
	total := b.N
	addr, err := to.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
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
	msg := &testpb.Ping{}
	window <- struct{}{}
	_ = addr.Send(b.Context(), from, msg) // establish the link before timing
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		window <- struct{}{}
		if err := addr.Send(b.Context(), from, msg); err != nil {
			b.Fatal(err)
		}
	}
	<-done
}

func BenchmarkLocalSendWindow(b *testing.B) {
	for _, w := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			a := lone(b, proc.Config{})
			benchWindow(b, a, a, w)
		})
	}
}

func BenchmarkRemoteSendWindow(b *testing.B) {
	for _, w := range []int{1, 16, 256} {
		b.Run(fmt.Sprintf("w=%d", w), func(b *testing.B) {
			c := proctest.New(b, "a", "b")
			benchWindow(b, c.Node("a"), c.Node("b"), w)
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
