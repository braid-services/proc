package proctest

import (
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/test/bufconn"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
)

// A killed node's dial is refused before it connects: a crashed node opens no
// connection. The peer accepts nothing, so a dial that tried would wait.
func TestDialOfAKilledNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := bufconn.Listen(1 << 10)
		defer func() { _ = ln.Close() }()
		c := &Cluster{t: t, nodes: map[string]*member{"b": {ln: ln}}, cut: map[[2]string]bool{}}
		a := &member{killed: true}
		if conn, err := c.dialer("a", a)(t.Context(), "b"); conn != nil || err == nil {
			t.Fatalf("dial of a killed node: conn %v, err %v", conn, err)
		}
	})
}

// A dial that connects while its node is killed is closed, not handed to the
// node: a crashed node sends nothing. No use of the API holds a dial between
// its two looks at the cluster, so the test holds the accept.
func TestDialConnectedAsItsNodeIsKilled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := bufconn.Listen(1 << 10) // b, which accepts when the test does
		defer func() { _ = ln.Close() }()
		c := &Cluster{t: t, nodes: map[string]*member{"b": {ln: ln}}, cut: map[[2]string]bool{}}
		a := &member{}
		type dialed struct {
			conn net.Conn
			err  error
		}
		done := make(chan dialed, 1)
		go func() {
			conn, err := c.dialer("a", a)(t.Context(), "b")
			done <- dialed{conn, err}
		}()
		synctest.Wait() // the dial waits for b to accept
		c.mu.Lock()
		a.killed = true
		c.mu.Unlock()
		server, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		got := <-done
		if got.conn != nil || got.err == nil || len(a.conns) != 0 {
			t.Fatalf("dial of a killed node: conn %v, err %v, %d conns kept", got.conn, got.err, len(a.conns))
		}
		if _, err := server.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("the connection it made is open: %v", err)
		}
	})
}

// Kill's wait for its peers' link-downs gives up after 5s: a peer that
// stops meanwhile announces none.
func TestAwaitGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		closed := make(chan struct{})
		close(closed)
		start := time.Now()
		await([]<-chan struct{}{closed, make(chan struct{}), make(chan struct{})})
		if d := time.Since(start); d != 5*time.Second {
			t.Fatalf("gave up after %v", d)
		}
	})
}

// A member keeps only the connections it dialed that are still open: each
// one a partition closes leaves its list, whatever number of cycles of dial,
// Partition and Heal it goes through.
func TestAMemberKeepsOnlyItsOpenConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New(t, "a", "b")
		to := proc.Named[*testpb.Ping]("b", "x")
		for range 4 {
			c.Heal("a", "b")
			_ = c.Node("a").SendTo(t.Context(), to, &testpb.Ping{}) // dials b
			synctest.Wait()
			c.Partition("a", "b")
			synctest.Wait()
		}
		c.mu.Lock()
		kept := len(c.nodes["a"].conns)
		c.mu.Unlock()
		if kept != 0 {
			t.Fatalf("a keeps %d connections, with no link", kept)
		}
	})
}
