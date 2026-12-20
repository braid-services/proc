package proc

import (
	"bytes"
	"context"
	"errors"
	"maps"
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

// An envelope fits, with the name of its body's type, up to the default
// MaxMessageSize less a frame's overhead, and not a byte past it.
func TestFitsUpToTheDefaultLimit(t *testing.T) {
	n := newTestNode(t, "a")
	for _, name := range []string{"", "a.T"} {
		limit := 4<<20 - frameOverhead - bytesField(len(name))
		for size, want := range map[int]error{limit: nil, limit + 1: ErrTooLarge} {
			env := sized(t, size)
			env.typeName = name
			if err := n.fits(env, 0); !errors.Is(err, want) {
				t.Errorf("a body of type %q, %d bytes over: %v", name, size-limit, err)
			}
		}
	}
}

// sizeBound, given metadataSize, is the size of an envelope with every field
// set to what takes most, at lengths either side of where a varint takes
// another byte, and no less when its text and bytes are empty.
func TestSizeBoundIsTheSizeOrJustOver(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 1 << 21} {
		env := &outEnv{typeName: strings.Repeat("x", n)}
		fill(t, env.ProtoReflect(), n)
		md, err := metadataSize(env.GetMetadata())
		if err != nil {
			t.Fatal(err)
		}
		if size, bound := proto.Size(&env.Envelope)+bytesField(n), sizeBound(env, md); bound < size || n > 0 && bound > size {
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

// A reply names its caller's node and its call, and neither process.
func TestAReplyNamesItsCallAlone(t *testing.T) {
	n := newTestNode(t, "a")
	env, err := n.replyEnv(2, 7, nil, procv1.Status_STATUS_OK, "")
	if err != nil {
		t.Fatal(err)
	}
	want := &procv1.Envelope{Kind: procv1.Kind_KIND_REPLY, Ref: 7, Status: procv1.Status_STATUS_OK}
	if !proto.Equal(&env.Envelope, want) || env.typeName != "" {
		t.Fatalf("reply %v of type %q, want %v", &env.Envelope, env.typeName, want)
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
	// The second grows most once made valid UTF-8: each invalid byte is three.
	for _, reason := range []string{strings.Repeat("x", 2*maxText), strings.Repeat("x\xff", maxText)} {
		if _, err := n.replyEnv(math.MaxUint64, math.MaxUint64, nil, procv1.Status_STATUS_ERROR, reason); err != nil {
			t.Fatal(err)
		}
	}
}

// A frame the dialer writes, in a buffer of its own or a pooled one, reads
// back as it was sent, and names each body type once. The writer keeps no
// burst's room.
// Guards I45.
func TestAFrameTheDialerWritesReadsBackAsSent(t *testing.T) {
	for _, body := range []int{10, 64 << 10} { // either side of gRPC's pooling threshold
		sent := []*procv1.Envelope{
			{Kind: procv1.Kind_KIND_SEND, FromId: 2, ToId: 3, Body: make([]byte, body)},
			{Kind: procv1.Kind_KIND_CALL, FromId: 2, ToName: "p", Ref: 7, Metadata: map[string]string{"k": "v"}},
			{Kind: procv1.Kind_KIND_REPLY, Ref: 7},
			{Kind: procv1.Kind_KIND_DOWN, FromId: 2, ToId: 3, Ref: 9},
		}
		types := []string{"a.T", "b.T", "a.T", ""}
		enc := &frameEncoder{}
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
		if !proto.Equal(&w, fr) || !slices.Equal(w.GetBodyTypes(), []string{"a.T", "b.T"}) {
			t.Errorf("body of %d bytes: wrote %v as %v", body, fr, &w)
		}
		for i, index := range []uint32{1, 2, 1, 0} {
			sent[i].BodyType = index
		}
		var in frameIn
		if err := proto.Unmarshal(b, &in); err != nil {
			t.Fatal(err)
		}
		if envs, got, err := in.envelopes(); err != nil || !equalEnvelopes(envs, sent) || !areTypes(got, types) {
			t.Fatalf("body of %d bytes: read back %v of types %v, %v", body, envs, got, err)
		}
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

// A link names a body type once, in the first frame with a body of it, which
// is not one that the body was left out of; a later frame gives its number
// alone, and leaves the names of a frame before it as they were. The reader
// of the link's frames finds each body's type.
// Guards I33, I45.
func TestALinkNamesABodyTypeOnce(t *testing.T) {
	var e frameEncoder
	var in frameIn
	var frames []*procv1.Frame
	steps := []struct{ bodies, named []string }{
		{[]string{"a.T", "b.T", "a.T"}, []string{"a.T", "b.T"}},
		{[]string{"b.T", "", "a.T"}, nil},
		{[]string{"c.T", "b.T", "d.T"}, []string{"c.T", "d.T"}},
		{[]string{"d.T", "a.T"}, nil},
	}
	for i, s := range steps {
		batch := queueable(make([]*procv1.Envelope, len(s.bodies)), s.bodies)
		_, size := built(&frameEncoder{types: maps.Clone(e.types)}, batch...)
		over := append(batch, &outEnv{typeName: "over.T"}) // never in the frame, nor named by it
		f, _ := e.frame(over, size)
		b, err := frameCodec{&e}.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		in.Reset()
		if err := proto.Unmarshal(b.Materialize(), &in); err != nil {
			t.Fatal(err)
		}
		if got, types, err := in.envelopes(); err != nil || len(got) != len(s.bodies) || !areTypes(types, s.bodies) {
			t.Errorf("frame %d, %v: read as %v of types %v, %v", i, f, got, types, err)
		}
		frames = append(frames, f)
	}
	for i, s := range steps {
		if got := frames[i].GetBodyTypes(); !slices.Equal(got, s.named) {
			t.Errorf("frame %d names %q, want %q", i, got, s.named)
		}
	}
}

// A link's frame is read-only and goes once: the codec writes the envelopes
// its encoder built a frame of last, in that frame or another, and refuses
// others in their place or appended to them, and any once they are written:
// a peer that read a frame twice would number its body types twice.
// Guards I45.
func TestTheCodecWritesOnlyTheFrameItsEncoderBuilt(t *testing.T) {
	e := &frameEncoder{}
	batch := []*outEnv{{Envelope: procv1.Envelope{ToName: "p"}}, {Envelope: procv1.Envelope{ToName: "q"}}}
	c := frameCodec{e}
	for name, change := range map[string]func(f *procv1.Frame) *procv1.Frame{
		"the same envelope in another slice": func(*procv1.Frame) *procv1.Frame {
			return &procv1.Frame{Envelopes: []*procv1.Envelope{&batch[0].Envelope}}
		},
		"another envelope": func(*procv1.Frame) *procv1.Frame {
			return &procv1.Frame{Envelopes: []*procv1.Envelope{&batch[1].Envelope}}
		},
		"none": func(*procv1.Frame) *procv1.Frame { return &procv1.Frame{} },
		"appended to": func(f *procv1.Frame) *procv1.Frame {
			return &procv1.Frame{Envelopes: append(f.Envelopes, &batch[1].Envelope)}
		},
	} {
		f, _ := e.frame(batch[:1], maxFrame)
		if _, err := c.Marshal(change(f)); !errors.Is(err, errFrameChanged) {
			t.Errorf("%s marshalled with %v", name, err)
		}
	}
	for name, change := range map[string]func(f *procv1.Frame) *procv1.Frame{
		"the frame built":          func(f *procv1.Frame) *procv1.Frame { return f },
		"its envelopes in another": func(f *procv1.Frame) *procv1.Frame { return &procv1.Frame{Envelopes: f.Envelopes} },
	} {
		f, _ := e.frame(batch[:1], maxFrame)
		if _, err := c.Marshal(change(f)); err != nil {
			t.Errorf("%s marshalled with %v", name, err)
		}
		if _, err := c.Marshal(change(f)); !errors.Is(err, errFrameChanged) {
			t.Errorf("%s marshalled again with %v", name, err)
		}
	}

	f, _ := e.frame(batch[:1], maxFrame)
	if e.written(); e.batch != nil { // a frame an interceptor kept
		t.Fatal("the encoder holds what it wrote")
	}
	for name, fr := range map[string]*procv1.Frame{"a frame let go of": f, "none, once one is": {}} {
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
				f.Envelopes[0] = &procv1.Envelope{ToName: "p", BodyType: 2, Body: f.Envelopes[0].Body}
			}, false},
			"another of its size and type in its slot": {func(f *procv1.Frame) {
				f.Envelopes[0] = &procv1.Envelope{ToName: "q", BodyType: 1, Body: f.Envelopes[0].Body}
			}, true},
		} {
			e := &frameEncoder{}
			f, _ := e.frame([]*outEnv{{Envelope: procv1.Envelope{ToName: "p", Body: make([]byte, body)}, typeName: "a.T"}}, maxFrame)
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

// So is a frame whose envelopes changed size by as much as each other, the
// frame being as large as before.
func TestTheCodecRefusesEnvelopesThatTradedSizes(t *testing.T) {
	e := &frameEncoder{}
	f, _ := e.frame([]*outEnv{{Envelope: procv1.Envelope{ToName: "p"}}, {Envelope: procv1.Envelope{ToName: "qq"}}}, maxFrame)
	f.Envelopes[0].ToName, f.Envelopes[1].ToName = "pp", "q"
	if _, err := (frameCodec{e}).Marshal(f); !errors.Is(err, errFrameChanged) {
		t.Errorf("marshalled with %v", err)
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
