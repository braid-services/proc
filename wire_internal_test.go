package proc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// An envelope fits up to the default MaxMessageSize less a frame's
// overhead, and not a byte past it.
func TestFitsUpToTheDefaultLimit(t *testing.T) {
	n := newTestNode(t, "a")
	limit := 4<<20 - frameOverhead
	if err := n.fits(sized(t, limit), 0); err != nil {
		t.Fatal(err)
	}
	if err := n.fits(sized(t, limit+1), 0); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a byte over: %v", err)
	}
}

// sizeBound, given metadataSize, is never under the size of an envelope
// with every field set, nor over it by more than scalarSlack, at lengths
// either side of where a varint takes another byte.
func TestSizeBoundIsTheSizeOrJustOver(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 1 << 21} {
		env := &outEnv{bodyType: strings.Repeat("x", n)}
		fill(t, env.ProtoReflect(), n)
		md, err := metadataSize(env.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if size, bound := proto.Size(&env.Envelope)+bytesField(n), sizeBound(env, md); bound < size || bound > size+scalarSlack {
			t.Fatalf("text %d long: bound %d, size %d", n, bound, size)
		}
	}
}

// fill sets every field of m, scalars to what encodes longest, and text,
// bytes and each of two metadata entries to n bytes. A field of a kind it
// does not know fails t, so that a field added to the wire is bounded too.
func fill(t *testing.T, m protoreflect.Message, n int) {
	t.Helper()
	text := strings.Repeat("x", n)
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		switch {
		case fd.IsMap() && fd.MapKey().Kind() == protoreflect.StringKind && fd.MapValue().Kind() == protoreflect.StringKind:
			mp := m.Mutable(fd).Map()
			for _, k := range []string{text, text + "y"} {
				mp.Set(protoreflect.ValueOfString(k).MapKey(), protoreflect.ValueOfString(text))
			}
		case fd.IsMap() || fd.IsList():
			t.Fatalf("%s: a field sizeBound does not know", fd.FullName())
		case fd.Kind() == protoreflect.MessageKind:
			fill(t, m.Mutable(fd).Message(), n)
		case fd.Kind() == protoreflect.EnumKind:
			m.Set(fd, protoreflect.ValueOfEnum(-1))
		case fd.Kind() == protoreflect.Uint64Kind:
			m.Set(fd, protoreflect.ValueOfUint64(math.MaxUint64))
		case fd.Kind() == protoreflect.Uint32Kind:
			m.Set(fd, protoreflect.ValueOfUint32(math.MaxUint32))
		case fd.Kind() == protoreflect.Int64Kind:
			m.Set(fd, protoreflect.ValueOfInt64(-1))
		case fd.Kind() == protoreflect.StringKind:
			m.Set(fd, protoreflect.ValueOfString(text))
		case fd.Kind() == protoreflect.BytesKind:
			m.Set(fd, protoreflect.ValueOfBytes([]byte(text)))
		default:
			t.Fatalf("%s: a field sizeBound does not know", fd.FullName())
		}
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
	if !proto.Equal(&env.Envelope, want) || env.bodyType != "" {
		t.Fatalf("reply %v of type %q, want %v", &env.Envelope, env.bodyType, want)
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

// A frame the dialer writes, in a buffer of its own or a pooled one, reads
// back as it was sent. It names each body type once, by index, and no
// incarnation of either end or its processes as each runs now, but that of
// one of an earlier incarnation. The writer's next frame names only its own
// body types, and it keeps no burst's room.
// Guards I45.
func TestAFrameTheDialerWritesReadsBackAsSent(t *testing.T) {
	const dialer, server = 7, 1 << 40
	for _, body := range []int{10, 64 << 10} { // either side of gRPC's pooling threshold
		sent := []*procv1.Envelope{
			{Kind: procv1.Kind_KIND_SEND, FromIncarnation: dialer, FromId: 2, ToIncarnation: server, ToId: 3, Body: make([]byte, body)},
			{Kind: procv1.Kind_KIND_CALL, FromIncarnation: dialer, FromId: 2, ToName: "p", Ref: 7, Metadata: map[string]string{"k": "v"}},
			{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: server, ToId: 3, Ref: 7},
			{Kind: procv1.Kind_KIND_SEND, FromIncarnation: dialer, ToIncarnation: server, ToId: 3}, // from the node
			{Kind: procv1.Kind_KIND_REPLY, ToIncarnation: server, Ref: 8},                          // to the node
			{Kind: procv1.Kind_KIND_DOWN, FromIncarnation: dialer - 1, FromId: 2, ToIncarnation: server, ToId: 3, Ref: 9},
		}
		types := []string{"a.T", "b.T", "a.T", "", "", ""}
		enc := &frameEncoder{self: dialer, to: server}
		fr, _ := built(enc, queueable(sent, types)...)
		got, err := frameCodec{enc}.Marshal(fr)
		if err != nil {
			t.Fatal(err)
		}
		b := got.Materialize()
		got.Free()
		var w procv1.Frame
		if err := proto.Unmarshal(b, &w); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(w.GetBodyTypes(), []string{"a.T", "b.T"}) {
			t.Errorf("body of %d bytes: body types %q", body, w.GetBodyTypes())
		}
		for i, env := range w.GetEnvelopes() {
			if i < len(sent)-1 && (env.GetFromIncarnation() != 0 || env.GetToIncarnation() != 0) {
				t.Errorf("body of %d bytes: envelope %d written as %v", body, i, env)
			}
		}
		in := frameIn{from: dialer, self: server}
		if err := proto.Unmarshal(b, &in); err != nil {
			t.Fatal(err)
		}
		if envs, got, err := in.envelopes(); err != nil || !equalEnvelopes(envs, sent) || !areTypes(got, types) {
			t.Fatalf("body of %d bytes: read back %v of types %v, %v", body, envs, got, err)
		}
	}

	e := frameEncoder{}
	built(&e, &outEnv{bodyType: "a.T"}, &outEnv{bodyType: "b.T"})
	next, _ := built(&e, &outEnv{bodyType: "b.T"})
	b, err := e.append(nil, next)
	if err != nil {
		t.Fatal(err)
	}
	var w procv1.Frame
	if err := proto.Unmarshal(b, &w); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(w.GetBodyTypes(), []string{"b.T"}) || w.GetEnvelopes()[0].GetBodyTypeIndex() != 1 {
		t.Fatalf("the next frame is written as %v", &w)
	}

	// What a burst's frame grew the encoder to, it lets go of: one of more
	// envelopes than a frame of the writer's holds.
	for envelopes, kept := range map[int]bool{poolEnvelopes: true, poolEnvelopes + 1: false} {
		e := frameEncoder{envs: make([]encodedEnv, envelopes)}
		built(&e, &outEnv{})
		if got := cap(e.envs) == envelopes; got != kept {
			t.Errorf("room for %d envelopes kept: %t", envelopes, got)
		}
	}
}

// A frame names its body types as the wire does, and what it was given
// stays as it was whatever the frames after it name: its table is theirs too
// as long as they name the same ones, and costs them nothing.
// Guards I33.
func TestAFramesBodyTypesStayAsTheyWere(t *testing.T) {
	var e frameEncoder
	var frames []*procv1.Frame
	names := [][]string{{"a.T", "b.T"}, {"a.T", "b.T", "c.T"}, {"a.T"}, {"a.T", "c.T", "d.T"}, {"b.T"}, {"b.T", "a.T"}}
	for _, types := range names {
		f, _ := built(&e, queueable(make([]*procv1.Envelope, len(types)), types)...)
		frames = append(frames, f)
	}
	for i, f := range frames {
		if got, ok := bodyTypes(f); !ok || !slices.Equal(got, names[i]) || !slices.Equal(f.GetBodyTypes(), names[i]) {
			t.Errorf("frame %d names %q, its envelopes %q; built of %q", i, f.GetBodyTypes(), got, names[i])
		}
		if cap(f.BodyTypes) != len(f.BodyTypes) {
			t.Errorf("frame %d's %d body types have room for %d: an append would write over a later frame's", i, len(f.BodyTypes), cap(f.BodyTypes))
		}
	}

	again := queueable(make([]*procv1.Envelope, 2), names[0])
	first, _ := built(&e, again...)
	next, _ := built(&e, again...)
	if &first.BodyTypes[0] != &next.BodyTypes[0] {
		t.Error("a frame of the last one's body types has a table of its own")
	}
}

// A link's frame is read-only: the codec writes the envelopes its encoder
// built a frame of last, in that frame or another, and refuses others in
// their place or appended to them, and any once they are written.
func TestTheCodecWritesOnlyTheFrameItsEncoderBuilt(t *testing.T) {
	e := &frameEncoder{}
	batch := []*outEnv{{Envelope: procv1.Envelope{ToName: "p"}}, {Envelope: procv1.Envelope{ToName: "q"}}}
	f, _ := e.frame(batch[:1], maxFrame)
	c := frameCodec{e}
	for name, fr := range map[string]*procv1.Frame{
		"the frame built":          f,
		"its envelopes in another": {Envelopes: f.Envelopes},
	} {
		if _, err := c.Marshal(fr); err != nil {
			t.Errorf("%s marshalled with %v", name, err)
		}
	}
	for name, fr := range map[string]*procv1.Frame{
		"the same envelope in another slice": {Envelopes: []*procv1.Envelope{&batch[0].Envelope}},
		"another envelope":                   {Envelopes: []*procv1.Envelope{&batch[1].Envelope}},
		"none":                               {},
		"appended to":                        {Envelopes: append(f.Envelopes, &batch[1].Envelope)},
	} {
		if _, err := c.Marshal(fr); !errors.Is(err, errFrameChanged) {
			t.Errorf("%s marshalled with %v", name, err)
		}
	}
	if e.written(); e.batch != nil {
		t.Fatal("the encoder holds what it wrote")
	}
	for name, fr := range map[string]*procv1.Frame{"a frame written already": f, "none, once one is": {}} {
		if _, err := c.Marshal(fr); !errors.Is(err, errFrameChanged) {
			t.Errorf("%s marshalled with %v", name, err)
		}
	}
}

// The codec writes an envelope as it is when the frame is written, and
// refuses the frame once one is of another size or body type than its
// encoder gave it, in a frame from gRPC's pool or not.
func TestTheCodecRefusesAnEnvelopeOfAnotherSizeOrType(t *testing.T) {
	for _, body := range []int{0, 4096} {
		for name, c := range map[string]struct {
			change  func(f *procv1.Frame)
			written bool
		}{
			"grown":                 {func(f *procv1.Frame) { f.Envelopes[0].Metadata = map[string]string{"k": "v"} }, false},
			"its type's name grown": {func(f *procv1.Frame) { f.BodyTypes = []string{"long.T"} }, false},
			"its type's name gone":  {func(f *procv1.Frame) { f.BodyTypes = nil }, false},
			"a type named too many": {func(f *procv1.Frame) { f.BodyTypes = append(f.BodyTypes, "b.T") }, false},
			"shrunk":                {func(f *procv1.Frame) { f.Envelopes[0].ToName = "" }, false},
			"another of another type in its slot": {func(f *procv1.Frame) {
				f.Envelopes[0] = &procv1.Envelope{ToName: "p", BodyTypeIndex: 2, Body: f.Envelopes[0].Body}
			}, false},
			"another of its size and type in its slot": {func(f *procv1.Frame) {
				f.Envelopes[0] = &procv1.Envelope{ToName: "q", BodyTypeIndex: 1, Body: f.Envelopes[0].Body}
			}, true},
		} {
			e := &frameEncoder{}
			f, _ := e.frame([]*outEnv{{Envelope: procv1.Envelope{ToName: "p", Body: make([]byte, body)}, bodyType: "a.T"}}, maxFrame)
			c.change(f)
			got, err := frameCodec{e}.Marshal(f)
			if !c.written {
				if !errors.Is(err, errFrameChanged) {
					t.Errorf("body of %d bytes, %s: marshalled with %v", body, name, err)
				}
				continue
			}
			var w procv1.Frame
			if err != nil || proto.Unmarshal(got.Materialize(), &w) != nil || w.GetEnvelopes()[0].GetToName() != "q" {
				t.Errorf("body of %d bytes, %s: written as %v, %v", body, name, &w, err)
			}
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
