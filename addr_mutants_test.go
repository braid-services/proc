package proc_test

import (
	"context"
	"errors"
	"maps"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// heldBy is a Names store in which one process, once set, holds every name.
type heldBy struct{ atomic.Pointer[proc.PID] }

func (*heldBy) Watch(context.Context) error { return nil }

func (h *heldBy) Lookup(string) (proc.PID, bool) {
	if pid := h.Load(); pid != nil {
		return *pid, true
	}
	return proc.PID{}, false
}

func (h *heldBy) Resolve(_ context.Context, name string) (proc.PID, bool, error) {
	pid, ok := h.Lookup(name)
	return pid, ok, nil
}

func (*heldBy) Claim(context.Context, string, proc.PID, proc.ClaimOptions, func(proc.ClaimEvent)) (proc.NameClaim, error) {
	return nil, errors.New("heldBy claims nothing")
}

// A CallMonitor of a global name whose holder places no monitor is Down at
// once, with noproc, on the holder's node.
func TestCallMonitorOfAGlobalIsDownOnItsHoldersNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := &heldBy{}
		c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.Names = names })}, "a", "b")
		names.Store(new(spawnEcho(t, c.Node("b")).PID()))
		w, got := watcher(t, c.Node("a"))
		g := proc.AddrOf[*testpb.Ping](proc.Global{Name: "ledger"})
		r, ref, err := g.CallMonitor[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1})
		if err != nil || r.GetN() != 2 {
			t.Fatalf("%v %v", r, err)
		}
		if m := recv(t, got); m.Down == nil || m.Down.Ref != ref || m.Down.PID.Node != "b" || m.Down.Reason != proc.ReasonNoProc {
			t.Fatalf("%+v", m.Down)
		}
	})
}

// CallLink returns the reply, typed, and ErrType for a reply of another type.
func TestCallLinkReturnsTheReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := proctest.New(t, "a").Node("a")
		w, _ := watcher(t, a)
		w.SetTrapExit(true) // echo links to nothing: an Exited, not w's end
		to := spawnEcho(t, a)
		if r, err := to.CallLink[*testpb.Pong](ctx(t), w, &testpb.Ping{N: 1}); err != nil || r.GetN() != 2 {
			t.Fatalf("%v %v", r, err)
		}
		if _, err := to.CallLink[*testpb.Ping](ctx(t), w, &testpb.Ping{N: 1}); !errors.Is(err, proc.ErrType) {
			t.Fatal(err)
		}
	})
}

// WithMetadata merges over what ctx carries, a single entry included.
func TestWithMetadataMergesOverOneEntry(t *testing.T) {
	ctx := proc.WithMetadata(t.Context(), proc.Metadata{"a": "1"})
	ctx = proc.WithMetadata(ctx, proc.Metadata{"b": "2"})
	if md := proc.MetadataFrom(ctx); !maps.Equal(md, proc.Metadata{"a": "1", "b": "2"}) {
		t.Fatal(md)
	}
}
