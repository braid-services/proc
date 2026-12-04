package proc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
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

// A reply names its caller and its call alone.
func TestAReplyNamesItsCallerAlone(t *testing.T) {
	n := newTestNode(t, "a")
	env, err := n.replyEnv(PID{Node: "b", Incarnation: 2, ID: 6}, 7, nil, procv1.Status_STATUS_OK, "")
	if err != nil {
		t.Fatal(err)
	}
	want := &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: 2, ToId: 6, Ref: 7, Status: procv1.Status_STATUS_OK}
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
	to := PID{Node: "b", Incarnation: math.MaxUint64, ID: math.MaxUint64}
	// The second grows most once made valid UTF-8: each invalid byte is three.
	for _, reason := range []string{strings.Repeat("x", 2*maxText), strings.Repeat("x\xff", maxText)} {
		if _, err := n.replyEnv(to, math.MaxUint64, nil, procv1.Status_STATUS_ERROR, reason); err != nil {
			t.Fatal(err)
		}
	}
}

// A frame the writer sized marshals to the bytes gRPC's codec makes of it,
// in a buffer of its own or a pooled one, and reads back as it was; one that
// cannot be marshalled fails as gRPC's codec would.
func TestFrameCodecMarshalsAsGRPCDoes(t *testing.T) {
	grpcCodec := encoding.GetCodecV2(grpcproto.Name)
	for _, body := range []int{10, 64 << 10} { // either side of gRPC's pooling threshold
		f := &procv1.Frame{Envelopes: []*procv1.Envelope{
			{Kind: procv1.Kind_KIND_SEND, ToName: "p", BodyType: "t", Body: make([]byte, body)},
			{Kind: procv1.Kind_KIND_CALL, Ref: 7, Metadata: map[string]string{"k": "v"}},
		}}
		frameOf(f.Envelopes, maxFrame)
		got, err := frameCodec{}.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		want, err := grpcCodec.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Materialize(), want.Materialize()) {
			t.Fatalf("body of %d bytes: the frame marshals unlike gRPC's codec", body)
		}
		var back procv1.Frame
		if err := (frameCodec{}).Unmarshal(got, &back); err != nil || !proto.Equal(&back, f) {
			t.Fatalf("body of %d bytes: read back %v, %v", body, &back, err)
		}
		got.Free()
		want.Free()

		f.Envelopes[0].BodyType = "\xff"
		frameOf(f.Envelopes, maxFrame)
		if _, err := (frameCodec{}).Marshal(f); err == nil {
			t.Fatalf("body of %d bytes: invalid UTF-8 marshalled", body)
		}
	}
}

// What is not a Frame, a stream interceptor's own message, goes through
// gRPC's codec, whose name the codec takes.
func TestFrameCodecLeavesOtherMessagesToGRPC(t *testing.T) {
	if name := (frameCodec{}).Name(); name != grpcproto.Name {
		t.Fatalf("named %q", name)
	}
	m := &procv1.Hello{Node: "b"}
	got, err := frameCodec{}.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := encoding.GetCodecV2(grpcproto.Name).Marshal(m)
	if !bytes.Equal(got.Materialize(), want.Materialize()) {
		t.Fatal("a Hello marshals unlike gRPC's codec")
	}
}
