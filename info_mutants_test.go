package proc_test

import (
	"testing"

	"braid.services/proc"
)

// Numbers in text are decimal (a NodeID's incarnation, an Op with no name),
// and a value just past an enum's names is named by its number.
func TestNumbersInText(t *testing.T) {
	if s := (proc.NodeID{Name: "n", Incarnation: 1234}).String(); s != "n#1234" {
		t.Error(s)
	}
	if s := proc.Op(10).String(); s != "op(10)" {
		t.Error(s)
	}
	if s := proc.ProcessState(4).String() + proc.LinkState(3).String(); s != "ProcessState(4)LinkState(3)" {
		t.Error(s)
	}
}
