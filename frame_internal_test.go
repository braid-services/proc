package proc

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Encodings to build frames from, field by field.
func tag(num protowire.Number, typ protowire.Type) []byte { return protowire.AppendTag(nil, num, typ) }

func varint(num protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(tag(num, protowire.VarintType), v)
}

func field(num protowire.Number, b []byte) []byte {
	return protowire.AppendBytes(tag(num, protowire.BytesType), b)
}

func str(num protowire.Number, s string) []byte { return field(num, []byte(s)) }

// envs is a frame of the encoded envelopes given.
func envs(encoded ...[]byte) []byte {
	var b []byte
	for _, e := range encoded {
		b = append(b, field(1, e)...)
	}
	return b
}

func marshal(t testing.TB, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// frameSeeds reach every branch of frameIn's parser: frames that decode,
// with every field of an envelope, and frames that do not, each way.
func frameSeeds(t testing.TB) [][]byte {
	full := &procv1.Envelope{
		Kind: procv1.Kind_KIND_CALL, FromId: 2, ToId: 4, ToName: "echo",
		Ref: 5, Status: procv1.Status_STATUS_TYPE, Reason: "why", BodyType: 1,
		Body: marshal(t, &procv1.Hello{Node: "x"}), TimeoutNanos: -1, Metadata: map[string]string{"k": "v", "": ""},
	}
	seeds := [][]byte{
		nil,
		marshal(t, &procv1.Frame{Envelopes: []*procv1.Envelope{full, full, {}}, BodyTypes: []string{"braid.proc.v1.Hello"}}),
		envs(nil),
		// Fields of a frame it does not know, or of a type not theirs.
		slices.Concat(varint(2, 7), envs(varint(1, 1)), varint(1, 3), str(3, "x")),
		slices.Concat(varint(3, 1), envs(varint(1, 2))),
		// Body types named before and after the envelopes of them, by an
		// index truncated to 32 bits, past the frame's body types, or not
		// UTF-8.
		slices.Concat(str(2, "braid.proc.v1.Hello"), envs(varint(8, 1)), envs(varint(8, 2)), str(2, "no.such.Type")),
		slices.Concat(envs(varint(8, 1<<32|1)), str(2, "a")),
		slices.Concat(str(2, "a"), envs(varint(8, 2))),
		slices.Concat(str(2, "\xff"), envs(varint(8, 1))),
		slices.Concat(tag(20, protowire.StartGroupType), varint(1, 1), tag(20, protowire.EndGroupType)),
		// Fields of an envelope it does not know, or of a type not theirs.
		envs(slices.Concat(str(1, "x"), varint(5, 1), tag(9, protowire.Fixed64Type), make([]byte, 8),
			tag(8, protowire.Fixed32Type), make([]byte, 4), tag(20, protowire.StartGroupType), tag(20, protowire.EndGroupType))),
		// Varints truncated to their field's type.
		envs(slices.Concat(varint(1, 1<<40|2), varint(2, 1<<63), varint(10, 1<<63))),
		// Metadata entries with a key or a value missing, repeated, of a
		// type not theirs, or beside a field they do not know.
		envs(slices.Concat(field(11, str(1, "k")), field(11, str(2, "v")), field(11, slices.Concat(str(1, "k"), str(2, "w"))),
			field(11, slices.Concat(varint(1, 5), varint(3, 1), str(4, "x"), str(2, "u"))),
			field(11, slices.Concat(str(1, "j"), str(2, "u"), str(3, "x"))))),
		// A body type no binary registers.
		slices.Concat(str(2, "no.such.Type"), envs(varint(8, 1), varint(8, 1))),
		// What does not decode: a tag, a varint, a length or a group cut
		// short, a field numbered 0, a varint too long, text not UTF-8.
		{0x80},
		{0x00},
		slices.Concat(tag(2, protowire.Fixed64Type), []byte{1, 2, 3}),
		slices.Concat(tag(1, protowire.BytesType), []byte{5, 1, 2}),
		envs([]byte{0x80}),
		envs(slices.Concat(tag(1, protowire.VarintType), []byte{0x80})),
		envs(slices.Concat(tag(1, protowire.VarintType), slices.Repeat([]byte{0xff}, 11))),
		envs(slices.Concat(tag(5, protowire.BytesType), []byte{5, 'a'})),
		envs(tag(3, protowire.EndGroupType)),
		envs(tag(20, protowire.StartGroupType)),
		envs(str(5, "\xff")),
		envs(str(7, "\xff")),
		envs(field(11, []byte{0x80})),
		envs(field(11, slices.Concat(tag(3, protowire.Fixed32Type), []byte{1}))),
		envs(field(11, slices.Concat(tag(1, protowire.BytesType), []byte{3, 'a'}))),
		envs(field(11, str(1, "\xff"))),
		envs(field(11, str(2, "\xff"))),
		// Field numbers at the largest, which decode, and past it, which do
		// not, in a frame, an envelope and a metadata entry.
		varint(protowire.MaxValidNumber, 1),
		envs(varint(protowire.MaxValidNumber, 1)),
		envs(field(11, varint(protowire.MaxValidNumber, 1))),
		protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1),
		envs(protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1)),
		envs(field(11, protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1))),
		// A frame whose last envelope does not decode, after one that does.
		slices.Concat(envs(varint(1, 1)), envs(str(5, "\xff"))),
	}
	for _, fr := range fuzzSeeds() {
		seeds = append(seeds, marshal(t, fr))
	}
	return seeds
}

// A tag cut short is refused as protowire reports it, and one numbering a
// field past the largest as protobuf refuses it.
func TestATagIsRefusedAsProtobufRefusesIt(t *testing.T) {
	if _, _, _, err := consumeTag([]byte{0x80}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("a tag cut short: %v", err)
	}
	if _, _, _, err := consumeTag(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3)); !errors.Is(err, errFieldNumber) {
		t.Errorf("a field number past the largest: %v", err)
	}
}

// A frame's envelopes are what protobuf decodes it into, unknown fields
// dropped, or, if protobuf does not decode it or an envelope names a body
// type the frame lacks, none: a frame is dispatched whole or not at all.
// Read through reflection, it is what protobuf decodes, and read so first,
// it is dispatched the same. Each frame is parsed four times, each with what
// the one before let go. Its envelopes, written as a dialer writes them,
// read back as they are.
// Guards I45.
func FuzzFrame(f *testing.F) {
	for _, b := range frameSeeds(f) {
		f.Add(b)
	}
	fd := (&procv1.Frame{}).ProtoReflect().Descriptor().Fields().ByNumber(1)
	f.Fuzz(func(t *testing.T, data []byte) {
		var want, full procv1.Frame
		wantErr := proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, &want)
		fullErr := proto.Unmarshal(data, &full)
		wire := proto.Clone(&full)
		types, named := bodyTypes(&want)
		wantOK := wantErr == nil && named
		for _, reflected := range []bool{false, true, false, true} {
			var in frameIn // its first frame: a link keeps the types its frames name
			if err := proto.Unmarshal(data, &in); err != nil {
				t.Fatal(err)
			}
			if reflected {
				in.ProtoReflect().Has(fd) // read through reflection first
			}
			got, gotTypes, err := in.envelopes()
			if (err == nil) != wantOK {
				t.Fatalf("read through reflection first: %t; parsed with error %v; protobuf decodes it with %v", reflected, err, wantErr)
			}
			if err == nil && !equalEnvelopes(got, want.GetEnvelopes()) {
				t.Fatalf("read through reflection first: %t; parsed %v\nprotobuf decodes %v", reflected, got, want.GetEnvelopes())
			}
			if err == nil && !areTypes(gotTypes, types) {
				t.Fatalf("read through reflection first: %t; body types %v, want %q", reflected, gotTypes, types)
			}
			if fullErr == nil && !proto.Equal(&in, wire) {
				t.Fatalf("reflection sees %v\nprotobuf decodes %v", &in.frame, wire)
			}
			in.Reset()
		}
		if wantOK {
			roundTrip(t, queueable(want.GetEnvelopes(), types))
		}
	})
}

// roundTrip checks that envs, written as a dialer writes them, are the frame
// its encoder built of them as protobuf decodes it, and read back as they
// are, in as many bytes as the encoder sized, and in no more than
// frameOverhead an envelope beyond what fits measures of each.
func roundTrip(t *testing.T, envs []*outEnv) {
	t.Helper()
	var types []string
	bound := 0
	for _, env := range envs {
		types = append(types, env.typeName)
		bound += proto.Size(&env.Envelope) + bytesField(len(env.typeName)) + frameOverhead
	}
	var e frameEncoder
	f, size := built(&e, envs...)
	b, err := e.encode(nil, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != size {
		t.Fatalf("wrote %d bytes, sized %d", len(b), size)
	}
	if len(b) > bound {
		t.Fatalf("wrote %d bytes, more than %d", len(b), bound)
	}
	var w procv1.Frame
	if err := proto.Unmarshal(b, &w); err != nil || !proto.Equal(&w, f) {
		t.Fatalf("wrote %v\nprotobuf decodes %v, %v", f, &w, err)
	}
	var in frameIn
	if err := proto.Unmarshal(b, &in); err != nil {
		t.Fatal(err)
	}
	if got, gotTypes, err := in.envelopes(); err != nil || !equalEnvelopes(got, f.GetEnvelopes()) || !areTypes(gotTypes, types) {
		t.Fatalf("wrote %v of types %q\nread back %v of types %v, %v", f, types, got, gotTypes, err)
	}
}

// areTypes reports whether types are those names gives, each as this binary
// registers it.
func areTypes(types []bodyType, names []string) bool {
	return slices.EqualFunc(types, names, func(t bodyType, name string) bool { return t == bodyTypeOf(name) })
}

func equalEnvelopes(a, b []*procv1.Envelope) bool {
	return slices.EqualFunc(a, b, func(a, b *procv1.Envelope) bool { return proto.Equal(a, b) })
}

// A frame read through reflection, as an interceptor or a stats handler
// may, is the frame that arrived, whichever read comes first, decoded once.
// What reflection changes in it is neither dispatched nor marshalled: the
// frame is read-only. One a codec of the server's own fills through
// reflection is the frame that codec made, and is refused.
func TestAFrameReadThroughReflectionIsTheFrameThatArrived(t *testing.T) {
	fr := &procv1.Frame{Envelopes: []*procv1.Envelope{{Kind: procv1.Kind_KIND_SEND, ToName: "x"}}}
	data := append(marshal(t, fr), varint(2, 7)...)
	fd := fr.ProtoReflect().Descriptor().Fields().ByNumber(1)
	received := func() (*frameIn, protoreflect.Message) {
		in := new(frameIn)
		if err := proto.Unmarshal(data, in); err != nil {
			t.Fatal(err)
		}
		return in, in.ProtoReflect()
	}
	for name, read := range map[string]func(protoreflect.Message) bool{
		"Range": func(m protoreflect.Message) bool {
			n := 0
			m.Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { n++; return true })
			return n == 1
		},
		"Has":        func(m protoreflect.Message) bool { return m.Has(fd) },
		"Get":        func(m protoreflect.Message) bool { return m.Get(fd).List().Len() == 1 },
		"GetUnknown": func(m protoreflect.Message) bool { return len(m.GetUnknown()) > 0 },
	} {
		if _, m := received(); !read(m) {
			t.Errorf("%s, read first, did not see the frame that arrived", name)
		}
	}

	y := protoreflect.ValueOfMessage((&procv1.Envelope{ToName: "y"}).ProtoReflect())
	for name, write := range map[string]func(protoreflect.Message){
		"Set": func(m protoreflect.Message) {
			l := m.NewField(fd).List()
			l.Append(y)
			m.Set(fd, protoreflect.ValueOfList(l))
		},
		"Mutable":    func(m protoreflect.Message) { m.Mutable(fd).List().Append(y) },
		"Clear":      func(m protoreflect.Message) { m.Clear(fd) },
		"SetUnknown": func(m protoreflect.Message) { m.SetUnknown(nil) },
	} {
		for _, readFirst := range []bool{false, true} {
			in, m := received()
			if readFirst {
				m.Has(fd)
			}
			write(m)
			if got, _, err := in.envelopes(); err != nil || len(got) != 1 || got[0].GetToName() != "x" {
				t.Errorf("%s, read first %t: dispatched %v, %v", name, readFirst, got, err)
			}
			if b, err := proto.Marshal(in); err != nil || proto.Size(in) != len(data) || !slices.Equal(b, data) {
				t.Errorf("%s, read first %t: marshalled %x, %v", name, readFirst, b, err)
			}
		}
	}

	in, m := received()
	if b, err := proto.Marshal(in); err != nil || proto.Size(in) != len(data) || !slices.Equal(b, data) {
		t.Errorf("proto.Marshal of the frame that arrived: %x, %v, size %d; it arrived as %x", b, err, proto.Size(in), data)
	}
	if in.decoded {
		t.Error("proto.Marshal or proto.Size decoded the frame")
	}
	var want procv1.Frame
	if err := proto.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if c, ok := proto.Clone(in).(*procv1.Frame); !ok || !proto.Equal(c, &want) {
		t.Errorf("proto.Clone of the frame that arrived: %v", c)
	}
	first := m.Get(fd).List().Get(0).Message().Interface()
	m.Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { return true })
	if m.Get(fd).List().Get(0).Message().Interface() != first {
		t.Error("a second read decoded the frame again")
	}

	in, m = received()
	m.Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { return true })
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(data, in); err != nil {
		t.Fatal(err)
	}
	if got := m.Get(fd).List().Len(); got != 2 {
		t.Errorf("a frame merged into one read before reads with %d envelopes, not 2", got)
	}
	if got, _, err := in.envelopes(); err != nil || len(got) != 2 {
		t.Errorf("a frame merged into one read before dispatches %d envelopes, %v; not 2", len(got), err)
	}
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal([]byte{0x80}, in); err != nil {
		t.Fatal(err)
	}
	if got, _, err := in.envelopes(); err == nil || got != nil {
		t.Errorf("a frame that does not decode, merged into one read before, dispatches %v, %v", got, err)
	}

	in, m = received()
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(envs(str(5, "\xff")), in); err != nil {
		t.Fatal(err)
	}
	if !m.Has(fd) {
		t.Error("a frame that does not decode read as none of it")
	}
	if got, _, err := in.envelopes(); err == nil || got != nil {
		t.Errorf("a frame read through reflection that does not decode dispatches %v, %v", got, err)
	}

	var empty frameIn
	if b, err := proto.Marshal(&empty); err != nil || len(b) != 0 || proto.Size(&empty) != 0 {
		t.Errorf("proto.Marshal of a frame nothing was read into: %x, %v", b, err)
	}

	var known frameIn
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &known); err != nil {
		t.Fatal(err)
	}
	if got, _, err := known.envelopes(); err != nil || len(got) != 1 || len(known.ProtoReflect().GetUnknown()) != 0 {
		t.Errorf("a frame unmarshalled with its unknown fields dropped: %v, %v, unknown %x", got, err, known.ProtoReflect().GetUnknown())
	}
	if known.Reset(); known.discard {
		t.Error("Reset kept how the last frame was unmarshalled")
	}
	var merged frameIn
	proto.Merge(&merged, fr)
	if !merged.ProtoReflect().Has(fd) {
		t.Error("reading a frame a codec unmarshalled through reflection emptied it")
	}
	if b, err := proto.Marshal(&merged); err != nil || proto.Size(&merged) != len(b) || !slices.Equal(b, marshal(t, fr)) {
		t.Errorf("proto.Marshal of a frame unmarshalled through reflection: %x, %v", b, err)
	}
	if got, _, err := merged.envelopes(); !errors.Is(err, errNotRaw) || got != nil {
		t.Errorf("a frame unmarshalled through reflection dispatches %v, %v", got, err)
	}
}

// A link holds nothing of a frame it dispatched: what it read and parsed the
// frame with goes back to a pool, emptied of what the envelopes held, unless
// it is too large to keep.
func TestALinkHoldsNothingOfAFrameItDispatched(t *testing.T) {
	var f frameIn
	if err := proto.Unmarshal(envs(str(5, "x")), &f); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got, _, err := f.envelopes(); err != nil || len(got) != 1 {
			t.Fatalf("parsing a frame again: %d envelopes, %v", len(got), err)
		}
	}
	// A frame read through reflection is dispatched as sent, however often
	// its envelopes are asked for.
	sent := &procv1.Envelope{FromId: 2, ToId: 1, BodyType: 1}
	var decoded frameIn
	if err := proto.Unmarshal(marshal(t, &procv1.Frame{Envelopes: []*procv1.Envelope{sent}, BodyTypes: []string{"a.T"}}), &decoded); err != nil {
		t.Fatal(err)
	}
	decoded.ProtoReflect().Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { return true })
	for range 2 {
		got, types, err := decoded.envelopes()
		if err != nil || !equalEnvelopes(got, []*procv1.Envelope{sent}) || !areTypes(types, []string{"a.T"}) {
			t.Fatalf("reading a decoded frame again: %v of types %v, %v", got, types, err)
		}
	}
	if decoded.Reset(); proto.Size(&decoded) != 0 {
		t.Error("Reset kept the frame reflection read")
	}
	f.Reset()
	if f.bufs != nil {
		t.Error("Reset kept what the frame was read with")
	}
	proto.Merge(&f, &procv1.Frame{Envelopes: []*procv1.Envelope{{ToName: "y"}}})
	if got, _, err := f.envelopes(); !errors.Is(err, errNotRaw) || got != nil {
		t.Errorf("a frame merged through reflection after Reset dispatches %v, %v", got, err)
	}

	for _, c := range []struct {
		bytes, envelopes int
		pooled           bool
	}{
		{poolBytes, poolEnvelopes, true},
		{poolBytes + 1, 0, false},
		{0, poolEnvelopes + 1, false},
	} {
		b := frameBufs{buf: make([]byte, 0, c.bytes), envs: make([]procv1.Envelope, c.envelopes)}
		if b.release() != c.pooled {
			t.Errorf("%d bytes and %d envelopes: pooled %t", c.bytes, c.envelopes, !c.pooled)
		}
	}
	// What append grew past them for a frame within them, the pool keeps.
	grown := frameBufs{envs: make([]procv1.Envelope, poolEnvelopes, 2*poolEnvelopes)}
	if !grown.release() {
		t.Error("a frame of as many envelopes as the pool keeps was not kept")
	}

	large := frameBufs{buf: make([]byte, 0, poolBytes+1), envs: []procv1.Envelope{{ToName: "x"}}, bodies: []bodyType{{name: "a.T"}}}
	large.ptrs = []*procv1.Envelope{&large.envs[0]}
	large.release()
	if large.envs[0].GetToName() != "" || large.ptrs[0] != nil || large.bodies[0] != (bodyType{}) {
		t.Error("what a frame was read with holds its envelopes once let go")
	}
}

// A link keeps each body type its frames name, with the type this binary
// registers under that name, if any yet, so that a later frame names it by
// its number alone. It keeps no more than maxTypeBytes of them: a peer that
// names more, or a type by a number not given yet, loses the link.
// Guards I18.
func TestALinkKeepsTheBodyTypesItsFramesName(t *testing.T) {
	var f frameIn
	read := func(frames ...[]byte) ([]bodyType, error) {
		f.Reset()
		if err := proto.Unmarshal(slices.Concat(frames...), &f); err != nil {
			t.Fatal(err)
		}
		_, types, err := f.envelopes()
		return types, err
	}
	hello := bodyType{"braid.proc.v1.Hello", (&procv1.Hello{}).ProtoReflect().Type()}
	none := bodyType{name: "no.such.Type"}
	for _, c := range []struct {
		frame []byte
		want  []bodyType
	}{
		{slices.Concat(envs(varint(8, 1)), str(2, hello.name)), []bodyType{hello}},
		{slices.Concat(envs(varint(8, 1)), envs(nil)), []bodyType{hello, {}}},
		{slices.Concat(str(2, none.name), envs(varint(8, 2)), envs(varint(8, 1))), []bodyType{none, hello}},
		{envs(varint(8, 2)), []bodyType{none}},
	} {
		if got, err := read(c.frame); err != nil || !slices.Equal(got, c.want) {
			t.Fatalf("%x: bodies of %v, %v; want %v", c.frame, got, err, c.want)
		}
	}
	if got, err := read(envs(varint(8, 3))); !errors.Is(err, errTypeIndex) || got != nil {
		t.Errorf("a body of a type the link has not named: %v, %v", got, err)
	}
	if _, err := read(str(2, "\xff")); !errors.Is(err, errNotUTF8) {
		t.Errorf("a name not UTF-8: %v", err)
	}

	name := strings.Repeat("a", maxTypeBytes/4-typeOverhead)
	f = frameIn{}
	if _, err := read(slices.Repeat(str(2, name), 4)); err != nil || len(f.types) != 4 {
		t.Fatalf("%d body types of maxTypeBytes: %v", len(f.types), err)
	}
	if _, err := read(str(2, "")); !errors.Is(err, errTypeBytes) {
		t.Errorf("one more: %v", err)
	}
}

// readerEnv is node a, whose process 5 runs nothing, so what a link delivers
// it waits in its mailbox, serving a link from b over a fake stream.
type readerEnv struct {
	p      *proc
	fs     *fakeStream
	served chan error
	downs  chan error
}

func newReaderEnv(t *testing.T, decode func(*procv1.Frame, proto.Message) error) readerEnv {
	t.Helper()
	downs := make(chan error, 1)
	n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Resolver: StaticResolver{}, Incarnation: 1,
		Hooks: []Hooks{{OnLinkDown: func(_ NodeID, err error) { downs <- err }}}})
	if err != nil {
		t.Fatal(err)
	}
	p := &proc{n: n, pid: PID{Node: "a", Incarnation: 1, ID: 5}, mbox: newMailbox(),
		accept: func(m proto.Message) bool { _, ok := m.(*procv1.Hello); return ok }}
	n.mu.Lock()
	n.procs.store(p)
	n.mu.Unlock()
	fs, served := serveDecoding(t, n, "1", decode)
	return readerEnv{p, fs, served, downs}
}

// frame is a frame of messages to process 5, one a body.
func (e readerEnv) frame(t *testing.T, bodies ...string) *procv1.Frame {
	t.Helper()
	var envs []*outEnv
	for _, b := range bodies {
		env := wire(procv1.Kind_KIND_SEND, PID{Node: "b", Incarnation: 1, ID: 7}, e.p.pid, "")
		if err := encodeBody(env, &procv1.Hello{Node: b}); err != nil {
			t.Fatal(err)
		}
		envs = append(envs, env)
	}
	return frameOf(envs...)
}

// received is what process 5's mailbox holds, a body each.
func (e readerEnv) received() []string {
	var got []string
	for it, ok := e.p.mbox.tryPop(); ok; it, ok = e.p.mbox.tryPop() {
		got = append(got, it.body.(*procv1.Hello).GetNode())
	}
	return got
}

// A link reads the frames its server's codec unmarshals through protobuf's
// methods, as gRPC's does, whether into an empty frame or merged into the
// one before. One a codec fills through reflection ends the link, and is
// not dispatched.
func TestALinkReadsFramesItsServersCodecUnmarshals(t *testing.T) {
	for name, decode := range map[string]func(*procv1.Frame, proto.Message) error{
		"methods": grpcDecode,
		"merging": func(fr *procv1.Frame, m proto.Message) error {
			return proto.UnmarshalOptions{Merge: true}.Unmarshal(marshal(t, fr), m)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newReaderEnv(t, decode)
				e.fs.recv <- e.frame(t, "x", "y")
				e.fs.recv <- e.frame(t, "z")
				e.fs.recv <- e.frame(t)
				synctest.Wait()
				if got := e.received(); !slices.Equal(got, []string{"x", "y", "z"}) {
					t.Fatalf("process 5 received %q", got)
				}
			})
		})
	}
	t.Run("reflection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newReaderEnv(t, func(fr *procv1.Frame, m proto.Message) error {
				var w procv1.Frame
				if err := proto.Unmarshal(marshal(t, fr), &w); err != nil {
					return err
				}
				proto.Reset(m)
				proto.Merge(m, &w)
				return nil
			})
			e.fs.recv <- e.frame(t, "x")
			if err := <-e.served; err != nil {
				t.Fatal(err)
			}
			if err := <-e.downs; status.Code(err) != codes.Internal {
				t.Errorf("the link went down with %v", err)
			}
			if got := e.received(); len(got) != 0 {
				t.Fatalf("process 5 received %q", got)
			}
		})
	})
}

// A frame that does not decode ends its link, and none of its envelopes is
// dispatched, not even those before the one that does not decode.
// Guards I45.
func TestAFrameThatDoesNotDecodeIsNotDispatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frames := 0
		var bad *frameIn
		e := newReaderEnv(t, func(fr *procv1.Frame, m proto.Message) error {
			b := marshal(t, fr)
			if frames++; frames == 2 {
				b = append(b, envs(str(5, "\xff"))...)
				bad = m.(*frameIn)
			}
			return proto.Unmarshal(b, m)
		})
		e.fs.recv <- e.frame(t, "x")
		e.fs.recv <- e.frame(t, "y")
		if err := <-e.served; err != nil {
			t.Fatal(err)
		}
		if err := <-e.downs; status.Code(err) != codes.Internal {
			t.Errorf("the link went down with %v", err)
		}
		if bad.bufs != nil {
			t.Error("the link holds the frame that did not decode")
		}
		if got := e.received(); !slices.Equal(got, []string{"x"}) {
			t.Fatalf("process 5 received %q", got)
		}
	})
}

// A type this binary registers after a link's frames first named it is found
// from then on.
func TestABodyTypeRegisteredLateIsFound(t *testing.T) {
	pkg := fmt.Sprint("late.v", time.Now().UnixNano()) // the registry forgets none: new each run
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: new(pkg + ".proto"), Package: new(pkg), MessageType: []*descriptorpb.DescriptorProto{{Name: new("M")}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	late := dynamicpb.NewMessageType(file.Messages().Get(0))
	var f frameIn
	read := func(b []byte) protoreflect.MessageType {
		t.Helper()
		f.Reset()
		if err := proto.Unmarshal(b, &f); err != nil {
			t.Fatal(err)
		}
		_, types, err := f.envelopes()
		if err != nil {
			t.Fatal(err)
		}
		return types[0].mt
	}
	if mt := read(slices.Concat(str(2, pkg+".M"), envs(varint(8, 1)))); mt != nil {
		t.Fatalf("found %v before it is registered", mt)
	}
	if err := protoregistry.GlobalTypes.RegisterMessage(late); err != nil {
		t.Fatal(err)
	}
	if mt := read(envs(varint(8, 1))); mt != late {
		t.Fatalf("found %v, want %v", mt, late)
	}
	if mt := f.types[0].mt; mt != late {
		t.Fatalf("kept %v: it is looked up for every body", mt)
	}
}
