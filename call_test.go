package proc_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// deadlineOf is the deadline of m's context, Msg.Context's over a parent
// with none.
func deadlineOf[M proto.Message](m proc.Msg[M]) (time.Time, bool) {
	ctx, cancel := m.Context(context.Background())
	defer cancel()
	return ctx.Deadline()
}

// A call's context has its caller's deadline: the same locally, and
// counted from arrival remotely.
func TestCallDeadlineReachesCallee(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		local, gotLocal := answering(t, a)
		remote, gotRemote := answering(t, b)

		d := time.Now().Add(time.Minute)
		ctx, cancel := context.WithDeadline(t.Context(), d)
		defer cancel()

		// Locally the callee sees the caller's own deadline.
		if _, err := local.Call[*testpb.Pong](ctx, a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if got, ok := deadlineOf(recv(t, gotLocal)); !ok || !got.Equal(d) {
			t.Fatalf("local deadline %v %v, want %v", got, ok, d)
		}

		// Remotely it is the time left, counted from arrival: the caller's
		// deadline, or a little after it.
		if _, err := remote.Call[*testpb.Pong](ctx, a, &testpb.Ping{N: 1}); err != nil {
			t.Fatal(err)
		}
		if got, ok := deadlineOf(recv(t, gotRemote)); !ok || got.Before(d) || got.Sub(d) > time.Second {
			t.Fatalf("remote deadline %v %v, want from %v", got, ok, d)
		}

		// A deadline too far off for unix nanoseconds, remote or local, is
		// still one in the future, not an overflow into the past.
		far, cancelFar := context.WithDeadline(t.Context(), time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC))
		defer cancelFar()
		for _, to := range []struct {
			addr proc.Addr[*testpb.Ping]
			got  <-chan proc.Msg[*testpb.Ping]
		}{{local, gotLocal}, {remote, gotRemote}} {
			if _, err := to.addr.Call[*testpb.Pong](far, a, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			m := recv(t, to.got)
			if got, ok := deadlineOf(m); !ok || got.Year() < 2262 {
				t.Fatalf("far deadline became %v %v", got, ok)
			}
			mctx, cancel := m.Context(t.Context())
			if mctx.Err() != nil {
				t.Fatal("a far deadline ended the context at once")
			}
			cancel()
		}

		// A caller with no deadline, and a send, give none.
		for _, to := range []struct {
			addr proc.Addr[*testpb.Ping]
			got  <-chan proc.Msg[*testpb.Ping]
		}{{local, gotLocal}, {remote, gotRemote}} {
			if _, err := to.addr.Call[*testpb.Pong](context.Background(), a, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			if got, ok := deadlineOf(recv(t, to.got)); ok {
				t.Fatalf("a call with no deadline has one: %v", got)
			}
			if err := to.addr.Send(ctx, a, &testpb.Ping{N: 1}); err != nil {
				t.Fatal(err)
			}
			m := recv(t, to.got)
			if got, ok := deadlineOf(m); ok || m.IsCall() {
				t.Fatalf("a send has a deadline: %v", got)
			}
		}
	})
}

// A callee's work for a caller that gave up can stop: the message's
// context ends when the caller stops waiting, and keeps its metadata.
func TestMsgContextEndsWithTheCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ended := make(chan error, 1)
		// The callee's deadline is the caller's in a bubble: a reply sent
		// when it ends could still win the caller's select.
		returned := make(chan struct{})
		slow, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ctx, cancel := m.Context(p.Context())
			defer cancel()
			if proc.MetadataFrom(ctx)["tenant"] != "acme" {
				t.Error("metadata lost")
			}
			<-ctx.Done() // work that outlives its caller's patience
			ended <- ctx.Err()
			<-returned
			return m.Reply(&testpb.Pong{}, nil) // nobody waits for it
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"}), 50*time.Millisecond)
		defer cancel()
		_, err = slow.Call[*testpb.Pong](ctx, a, &testpb.Ping{N: 1})
		close(returned)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("want the caller's deadline, got %v", err)
		}
		select {
		case err := <-ended:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("the callee's context ended with %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the callee's context outlived its caller")
		}
	})
}

// A call whose ctx is already done sends nothing, even over a live link.
func TestCallWithADoneContextSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		got := make(chan struct{}, 1)
		echo, err := c.Node("b").Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				got <- struct{}{}
				_ = m.Reply(m.Body, nil)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := echo.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err) // the link is up
		}
		<-got
		done, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := echo.Call[*testpb.Ping](done, a, &testpb.Ping{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		// Anything sent would arrive before this call's own message.
		if _, err := echo.Call[*testpb.Ping](t.Context(), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		<-got
		select {
		case <-got:
			t.Fatal("the call with a done ctx was sent")
		default:
		}
	})
}

func TestLeftoverCallsFailFast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		block := make(chan struct{})
		e, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error { <-block; return nil })
		errc := make(chan error, 1)
		go func() { _, err := e.Call[*testpb.Pong](t.Context(), a, &testpb.Ping{}); errc <- err }()
		time.Sleep(50 * time.Millisecond)
		close(block)
		select {
		case err := <-errc:
			if !errors.Is(err, proc.ErrNoProc) {
				t.Fatalf("got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("call hung")
		}
	})
}

func TestCallFailsWhenCalleeExitsMidCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		// The callee takes the request and exits without replying.
		quitter, _ := b.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			_, err := p.Receive()
			return err
		})
		if _, err := quitter.Call[*testpb.Pong](ctx(t), a, &testpb.Ping{}); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("got %v", err)
		}
	})
}

// A panic after Reply takes the call must not leave the caller waiting.
// Guards I30, I36.
func TestAReplyThatPanicsFailsTheCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		for _, caller := range []string{"a", "b"} {
			callee, err := c.Node("a").Spawn(func(p *proc.Process[*testpb.Ping]) error {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				return m.Reply(nil, panickingError{})
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := callee.Call[*testpb.Pong](ctx(t), c.Node(caller), &testpb.Ping{}); err != proc.ErrNoProc {
				t.Fatalf("caller %s: %v, want ErrNoProc", caller, err)
			}
		}
	})
}

// A process can hand a call to another to answer, on its node or another:
// the answer leaves from the node that took the call.
func TestReplyThroughAnotherProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		for _, answerer := range []string{"a", "b"} {
			for _, caller := range []string{"a", "b"} {
				jobs := make(chan proc.Msg[*testpb.Ping], 1)
				front, err := c.Node("a").Spawn(func(p *proc.Process[*testpb.Ping]) error {
					m, err := p.Receive()
					if err != nil {
						return err
					}
					jobs <- m
					_, err = p.Receive() // stays up: nothing answers for it on exit
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.Node(answerer).Spawn(func(p *proc.Process[*testpb.Ping]) error {
					return (<-jobs).Reply(&testpb.Ping{N: 7}, nil)
				}); err != nil {
					t.Fatal(err)
				}
				resp, err := front.Call[*testpb.Ping](ctx(t), c.Node(caller), &testpb.Ping{N: 1})
				if err != nil || resp.GetN() != 7 {
					t.Fatalf("taken on a, answered on %s, called from %s: %v, %v", answerer, caller, resp, err)
				}
			}
		}
	})
}

// slowError's text waits for its gate: the error of a Reply that has taken
// its call and has yet to answer it.
type slowError struct{ g *gate }

func (e slowError) Error() string { e.g.pass(); return "slow" }

// A call is answered by the Reply that takes it, however long that Reply
// takes to send the answer: a second Reply meanwhile is dropped, whether
// the caller is on the callee's node or another.
// Guards I30.
func TestASecondReplyIsDropped(t *testing.T) {
	for _, caller := range []string{"a", "b"} {
		t.Run(caller, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := proctest.New(t, "a", "b")
				to, calls := held(t, c.Node("a"))
				answered := make(chan error, 1)
				go func() {
					_, err := to.Call[*testpb.Pong](ctx(t), c.Node(caller), &testpb.Ping{})
					answered <- err
				}()
				m := within(t, calls, "call")
				g := newGate(t)
				first := make(chan error, 1)
				go func() { first <- m.Reply(nil, slowError{g}) }()
				<-g.entered // the first Reply has taken the call
				if err := m.Reply(&testpb.Pong{}, nil); err != nil {
					t.Fatal(err)
				}
				g.open()
				if err := <-first; err != nil {
					t.Fatal(err)
				}
				err := within(t, answered, "answer")
				if re, ok := errors.AsType[*proc.RemoteError](err); !ok || re.Msg != "slow" {
					t.Fatalf("the caller got %v, not the first Reply's answer", err)
				}
			})
		})
	}
}

// A call left open when its process exits is answered by the exit: a Reply
// that comes later sends its caller's node nothing.
// Guards I30.
func TestAReplyAfterTheExitIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		to, calls := held(t, a)
		answered := make(chan error, 1)
		go func() {
			_, err := to.Call[*testpb.Pong](ctx(t), c.Node("b"), &testpb.Ping{})
			answered <- err
		}()
		m := within(t, calls, "call")
		if err := a.Exit(ctx(t), to, "bye"); err != nil {
			t.Fatal(err)
		}
		if err := within(t, answered, "answer"); !errors.Is(err, proc.ErrNoProc) {
			t.Fatalf("a call its callee left open: %v", err)
		}
		synctest.Wait()
		sent := func() (n uint64) {
			for _, l := range a.Info().Links {
				if l.Outbound {
					n += l.Messages
				}
			}
			return n
		}
		before := sent()
		if err := m.Reply(&testpb.Pong{}, nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if after := sent(); before == 0 || after != before {
			t.Fatalf("%d envelopes sent by the exit, %d with a Reply after it", before, after)
		}
	})
}

// A restarted node reuses its call refs, so a reply meant for its earlier
// incarnation must not answer the new one's call with the same ref.
// Guards I08, I30.
func TestReplyToAnEarlierIncarnationIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		held, release, replied := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			close(held)
			<-release
			replied <- m.Reply(&testpb.Ping{}, nil) // to b's first incarnation
			return nil
		}, proc.WithName("hold")); err != nil {
			t.Fatal(err)
		}
		received := make(chan struct{}, 1)
		if _, err := a.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return err
				}
				if m.Body.GetN() == 1 {
					received <- struct{}{} // and never answers
					continue
				}
				_ = m.Reply(m.Body, nil)
			}
		}, proc.WithName("x")); err != nil {
			t.Fatal(err)
		}

		go func() {
			_, _ = proc.Named[*testpb.Ping]("a", "hold").Call[*testpb.Ping](context.Background(), c.Node("b"), &testpb.Ping{})
		}()
		<-held
		c.Kill("b")
		b := c.Restart("b")

		// The new b's first call has the ref the old b's had.
		pending := make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			_, err := proc.Named[*testpb.Ping]("a", "x").Call[*testpb.Ping](ctx, b, &testpb.Ping{N: 1})
			pending <- err
		}()
		<-received
		close(release)
		if err := <-replied; err != nil {
			t.Fatalf("the stale reply was not sent: %v", err)
		}
		// A reply sent after the stale one reaches b after it, on the same link.
		if _, err := proc.Named[*testpb.Ping]("a", "x").Call[*testpb.Ping](t.Context(), b, &testpb.Ping{N: 2}); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-pending:
			t.Fatalf("the call was answered by a reply to the earlier b: %v", err)
		default:
		}
		cancel()
		if err := <-pending; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// deadlineEcho answers a call with its deadline in Unix nanoseconds, 0 for
// none.
func deadlineEcho(p *proc.Process[*testpb.Ping]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		var at int64
		if d, ok := deadlineOf(m); ok {
			at = d.UnixNano()
		}
		_ = m.Reply(&testpb.Pong{N: at}, nil)
	}
}

// pastDeadline is a context whose deadline has passed and that is not done
// yet: its timer has still to fire.
type pastDeadline struct{ context.Context }

func (pastDeadline) Deadline() (time.Time, bool) { return time.Now().Add(-time.Second), true }

// A remote call whose deadline has just passed still has one at its callee.
func TestACallWhoseDeadlineJustPassedStillHasOne(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		callee, err := c.Node("b").Spawn(deadlineEcho)
		if err != nil {
			t.Fatal(err)
		}
		r, err := callee.Call[*testpb.Pong](pastDeadline{t.Context()}, c.Node("a"), &testpb.Ping{})
		if err != nil || r.N == 0 {
			t.Fatalf("got %v, %v", r, err)
		}
	})
}

// A deadline past what Unix nanoseconds can say is the latest they can; one
// short of it is itself.
func TestDeadlinesNearTheLatest(t *testing.T) {
	n := lone(t, proc.Config{})
	callee, err := n.Spawn(deadlineEcho)
	if err != nil {
		t.Fatal(err)
	}
	latest := time.Unix(0, math.MaxInt64)
	for _, tc := range []struct {
		deadline time.Time
		want     int64
	}{
		{latest.Add(-time.Second / 2), math.MaxInt64 - int64(time.Second/2)},
		{latest.Add(time.Second / 2), math.MaxInt64},
	} {
		ctx, cancel := context.WithDeadline(t.Context(), tc.deadline)
		r, err := callee.Call[*testpb.Pong](ctx, n, &testpb.Ping{})
		cancel()
		if err != nil || r.N != tc.want {
			t.Fatalf("deadline %v: got %v, %v", tc.deadline, r, err)
		}
	}
}

// A call pending on a peer whose link ended with no error fails with
// ErrNoConnection as its LinkError's cause.
func TestACallOnALinkThatEndedCleanlyFailsWithNoConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		called := make(chan struct{})
		silent, err := b.Spawn(func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			close(called)
			_, err := p.Receive()
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		failed := make(chan error, 1)
		go func() {
			_, err := silent.Call[*testpb.Pong](context.Background(), a, &testpb.Ping{})
			failed <- err
		}()
		<-called
		if !b.Disconnect("a") {
			t.Fatal("no link from a")
		}
		err = <-failed
		if le, ok := errors.AsType[*proc.LinkError](err); !ok || le.Err != proc.ErrNoConnection {
			t.Fatalf("got %v", err)
		}
	})
}

// A local call allocates nothing of its own: the channel its answer comes
// on is reused once answered.
func TestALocalCallAllocatesNothing(t *testing.T) {
	n := lone(t, proc.Config{})
	back, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(m.Body, nil)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	req := &testpb.Ping{N: 1}
	if got := testing.AllocsPerRun(100, func() { _, _ = back.Call[*testpb.Ping](context.Background(), n, req) }); got != 0 {
		t.Fatalf("a local call allocated %v times", got)
	}
}
