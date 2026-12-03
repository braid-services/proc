package proctest_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"
)

// holder spawns on n a process that claims name with opts and then waits for
// release alone, as a process stuck in a call does: its node's stop does not
// end it. Its claim comes back.
func holder(t *testing.T, n *proc.Node, release <-chan struct{}, name string, opts ...proc.ClaimOption) *proc.Claim {
	t.Helper()
	type claimed struct {
		c   *proc.Claim
		err error
	}
	ch := make(chan claimed, 1)
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		c, err := p.Claim(p.Context(), name, opts...)
		ch <- claimed{c, err}
		if err != nil {
			return err
		}
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got := <-ch
	if got.err != nil {
		t.Fatalf("claim of %s: %v", name, got.err)
	}
	return got.c
}

// held lists the names the store holds.
func held(s *proctest.Names) []string {
	var names []string
	for _, g := range s.List("", 0) {
		names = append(names, g.Name)
	}
	return names
}

// RestoreNames makes again the KeepOnLoss claims of the node it names, and
// leaves another node's cut off.
func TestRestoreNamesOfOneNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		release := make(chan struct{})
		defer close(release)
		onA := holder(t, c.Node("a"), release, "room:a", proc.KeepOnLoss())
		onB := holder(t, c.Node("b"), release, "room:b", proc.KeepOnLoss())
		c.CutNames("a")
		c.CutNames("b")
		c.RestoreNames("a")
		if got := held(c.Names()); !slices.Equal(got, []string{"room:a"}) || !onA.Held() || onB.Held() {
			t.Fatalf("with a restored: held %v, room:a %v, room:b %v", got, onA.Held(), onB.Held())
		}
		c.RestoreNames("b")
		if got := held(c.Names()); !slices.Equal(got, []string{"room:a", "room:b"}) || !onB.Held() {
			t.Fatalf("with b restored: held %v, room:b %v", got, onB.Held())
		}
	})
}

// Kill frees the names its node's processes held, as a lease ends with a
// crashed node, those of a process that outlives its node's stop too; a
// KeepOnLoss claim the node lost is not made again. Other nodes' names stay.
func TestKillFreesNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		release := make(chan struct{})
		defer func() {
			// The killed nodes' Stops have stopped waiting for releases before
			// the stuck processes exit and release their names.
			synctest.Wait()
			close(release)
		}()
		hall := holder(t, c.Node("a"), release, "hall", proc.KeepOnLoss())
		holder(t, c.Node("b"), release, "ledger")
		c.Kill("b")
		if got := held(c.Names()); !slices.Equal(got, []string{"hall"}) {
			t.Fatalf("held after b's kill: %v", got)
		}

		room := holder(t, c.Restart("b"), release, "room", proc.KeepOnLoss())
		c.CutNames("a")
		c.CutNames("b")
		c.Kill("b")
		c.RestoreNames("a")
		c.RestoreNames("b")
		if got := held(c.Names()); !slices.Equal(got, []string{"hall"}) || !hall.Held() || room.Held() {
			t.Fatalf("held after the names came back: %v, hall %v, room %v", got, hall.Held(), room.Held())
		}
	})
}

// A claim or a Resolve fails with its ctx once that is done, and with
// ErrNamesUnreachable while its node is cut off from the names.
func TestNamesOutOfReach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		claim := func(ctx context.Context) error {
			errs := make(chan error, 1)
			if _, err := a.Spawn(func(p *proc.Process[proto.Message]) error {
				_, err := p.Claim(ctx, "ledger")
				errs <- err
				return err
			}); err != nil {
				t.Fatal(err)
			}
			return <-errs
		}
		done, cancel := context.WithCancel(t.Context())
		cancel()
		if _, _, err := a.Names().Resolve(done, "ledger"); !errors.Is(err, context.Canceled) {
			t.Fatalf("resolve with a done ctx: %v", err)
		}
		if err := claim(done); !errors.Is(err, context.Canceled) {
			t.Fatalf("claim with a done ctx: %v", err)
		}
		c.CutNames("a")
		if _, _, err := a.Names().Resolve(t.Context(), "ledger"); !errors.Is(err, proctest.ErrNamesUnreachable) {
			t.Fatalf("resolve while cut off: %v", err)
		}
		if err := claim(t.Context()); !errors.Is(err, proctest.ErrNamesUnreachable) {
			t.Fatalf("claim while cut off: %v", err)
		}
		c.RestoreNames("a")
		if err := claim(t.Context()); err != nil {
			t.Fatalf("claim once restored: %v", err)
		}
	})
}
