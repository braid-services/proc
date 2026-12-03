package proc_test

import (
	"testing"

	"braid.services/proc"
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

// Numbers in text are decimal (a NodeID's incarnation, an Op with no name),
// and a value just past an enum's names is named by its number.
func TestNumbersInText(t *testing.T) {
	if s := (proc.NodeID{Name: "n", Incarnation: 1234}).String(); s != "n#1234" {
		t.Error(s)
	}
	if s := proc.Op(10).String(); s != "op(10)" {
		t.Error(s)
	}
	if s := proc.State(4).String() + proc.LinkState(3).String(); s != "State(4)LinkState(3)" {
		t.Error(s)
	}
}
