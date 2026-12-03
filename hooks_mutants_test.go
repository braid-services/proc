package proc_test

import (
	"slices"
	"testing"

	"braid.services/proc"
)

// doneNamer is a Hooks whose Done adds its name to ran.
type doneNamer struct {
	proc.NopHooks
	name string
	ran  *[]string
}

func (h doneNamer) OnSend(_ proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
	return md, func(error) { *h.ran = append(*h.ran, h.name) }
}

// Every joined hook's Done runs, the last hook's first.
func TestJoinedDonesAllRunInReverse(t *testing.T) {
	for _, names := range [][]string{{"a"}, {"a", "b"}, {"a", "b", "c"}} {
		var ran []string
		hs := []proc.Hooks{proc.NopHooks{}} // joined even for one Done
		for _, name := range names {
			hs = append(hs, doneNamer{name: name, ran: &ran})
		}
		_, done := proc.JoinHooks(hs...).OnSend(proc.SendInfo{}, nil)
		done(nil)
		want := slices.Clone(names)
		slices.Reverse(want)
		if !slices.Equal(ran, want) {
			t.Errorf("%v: ran %v", names, ran)
		}
	}
}
