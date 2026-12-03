package proc

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// An envelope fits up to the default MaxMessageSize less a frame's
// overhead, and not a byte past it.
func TestFitsUpToTheDefaultLimit(t *testing.T) {
	n := newTestNode(t, "a")
	limit := 4<<20 - frameOverhead
	if err := n.fits(sized(t, limit)); err != nil {
		t.Fatal(err)
	}
	if err := n.fits(sized(t, limit+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a byte over: %v", err)
	}
}

// A reply names its caller, and of the replier only the incarnation, which
// the PID of the process its call's watch was placed on takes.
func TestAReplyCarriesTheRepliersIncarnationAlone(t *testing.T) {
	n := newTestNode(t, "a")
	env, err := n.replyEnv(PID{Node: "a", Incarnation: 1, ID: 5}, PID{Node: "b", Incarnation: 2, ID: 6}, 7, nil, procv1.Status_STATUS_OK, "")
	if err != nil {
		t.Fatal(err)
	}
	want := &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, FromIncarnation: 1, ToIncarnation: 2, ToId: 6, Ref: 7, Status: procv1.Status_STATUS_OK}
	if !proto.Equal(env, want) {
		t.Fatalf("reply %v, want %v", env, want)
	}
}

// A reply with no body fits the least MaxMessageSize, whatever its reason:
// reply falls back on one for an answer that cannot be carried.
func TestABodylessReplyFitsTheLeastMessageSize(t *testing.T) {
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1, MaxMessageSize: minMessageSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	from := PID{Node: "a", Incarnation: math.MaxUint64, ID: math.MaxUint64}
	to := PID{Node: "b", Incarnation: math.MaxUint64, ID: math.MaxUint64}
	// The second grows most once made valid UTF-8: each invalid byte is three.
	for _, reason := range []string{strings.Repeat("x", 2*maxText), strings.Repeat("x\xff", maxText)} {
		if _, err := n.replyEnv(from, to, math.MaxUint64, nil, procv1.Status_STATUS_ERROR, reason); err != nil {
			t.Fatal(err)
		}
	}
}
