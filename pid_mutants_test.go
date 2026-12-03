package proc_test

import (
	"errors"
	"testing"
	"testing/synctest"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

// A PID's and a Ref's text, which tools parse, give their numbers in decimal.
func TestPIDAndRefTextIsDecimal(t *testing.T) {
	if s := (proc.PID{Node: "n", Incarnation: 1234, ID: 5678}).String(); s != "<n.1234.5678>" {
		t.Error(s)
	}
	if s := (proc.Ref{Node: "n", ID: 1234}).String(); s != "#n.1234" {
		t.Error(s)
	}
}

// A process told to exit ends with the reason it was told, whatever its
// function returns then.
func TestExitReasonOutlastsWhatTheProcessReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		w, downs := watcher(t, n)
		for _, ret := range []error{nil, errors.New("own")} {
			addr, err := n.Spawn(func(p *proc.Process[*testpb.Ping]) error {
				_, _ = p.Receive()
				return ret
			})
			if err != nil {
				t.Fatal(err)
			}
			ref := w.Monitor(addr)
			if err := n.Exit(ctx(t), addr, "told"); err != nil {
				t.Fatal(err)
			}
			if m := recv(t, downs); m.Down == nil || m.Down.Ref != ref || m.Down.Reason != "told" {
				t.Fatalf("returning %v: %+v", ret, m.Down)
			}
		}
	})
}
