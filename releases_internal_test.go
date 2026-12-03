package proc

import (
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"
)

// A process holds a count in n.releases until its terminate returns, so the
// releases terminate starts never join that WaitGroup from zero.
func TestAProcessHoldsReleasesUntilItExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		stop := make(chan struct{})
		if _, err := n.Spawn(func(*Process[proto.Message]) error { <-stop; return nil }); err != nil {
			t.Fatal(err)
		}
		released := make(chan struct{})
		go func() { n.releases.Wait(); close(released) }()
		synctest.Wait()
		select {
		case <-released:
			t.Fatal("no count held while the process runs")
		default:
		}
		close(stop)
		synctest.Wait()
		select {
		case <-released:
		default:
			t.Fatal("the count outlived the process")
		}
	})
}
