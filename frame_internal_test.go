package proc

import (
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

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
		Kind: procv1.Kind_KIND_CALL, FromIncarnation: 1, FromId: 2, ToIncarnation: 3, ToId: 4, ToName: "echo",
		Ref: 5, Status: procv1.Status_STATUS_TYPE, Reason: "why", BodyType: "braid.proc.v1.Hello",
		Body: marshal(t, &procv1.Hello{Node: "x"}), Hello: &procv1.Hello{Node: "b", Incarnation: 1, Version: protoVersion, Session: 2},
		TimeoutNanos: -1, Metadata: map[string]string{"k": "v", "": ""},
	}
	seeds := [][]byte{
		nil,
		marshal(t, &procv1.Frame{Envelopes: []*procv1.Envelope{full, full, {}}}),
		envs(nil),
		// Fields of a frame it does not know, or of a type not theirs.
		slices.Concat(varint(2, 7), envs(varint(1, 1)), varint(1, 3), str(3, "x")),
		slices.Concat(varint(3, 1), envs(varint(1, 2))),
		// Body types named by index, before and after the envelopes that
		// name them, beside one named inline or by both, by an index
		// truncated to 32 bits, past the frame's body types, or not UTF-8.
		slices.Concat(str(2, "braid.proc.v1.Hello"), envs(varint(14, 1)), envs(slices.Concat(str(10, "x"), varint(14, 2))), str(2, "no.such.Type")),
		slices.Concat(envs(varint(14, 1<<32|1)), envs(str(10, "x")), str(2, "a")),
		slices.Concat(str(2, "a"), envs(varint(14, 2))),
		slices.Concat(str(2, "\xff"), envs(varint(14, 1))),
		// Incarnations of processes and of the nodes, from the dialer and to
		// it, and those a reply and a target by name leave as they are.
		envs(slices.Concat(varint(2, 3), varint(3, 1), varint(4, 1<<40), varint(5, 2))),
		envs(slices.Concat(varint(2, 3), varint(4, 1<<40), varint(5, 2))),
		envs(slices.Concat(varint(1, uint64(procv1.Kind_KIND_REPLY)), varint(2, 3), varint(4, 1<<40))),
		envs(slices.Concat(varint(2, 3), varint(4, 1<<40), str(6, "n"))),
		slices.Concat(tag(20, protowire.StartGroupType), varint(1, 1), tag(20, protowire.EndGroupType)),
		// Fields of an envelope it does not know, or of a type not theirs.
		envs(slices.Concat(str(1, "x"), varint(6, 1), tag(11, protowire.Fixed64Type), make([]byte, 8),
			tag(14, protowire.Fixed32Type), make([]byte, 4), tag(20, protowire.StartGroupType), tag(20, protowire.EndGroupType))),
		// Varints truncated to their field's type.
		envs(slices.Concat(varint(1, 1<<40|2), varint(8, 1<<63), varint(13, 1<<63))),
		// A Hello in two parts, merged.
		envs(slices.Concat(field(12, marshal(t, &procv1.Hello{Node: "b"})), field(12, marshal(t, &procv1.Hello{Incarnation: 2})))),
		// Metadata entries with a key or a value missing, repeated, of a
		// type not theirs, or beside a field they do not know.
		envs(slices.Concat(field(15, str(1, "k")), field(15, str(2, "v")), field(15, slices.Concat(str(1, "k"), str(2, "w"))),
			field(15, slices.Concat(varint(1, 5), varint(3, 1), str(4, "x"), str(2, "u"))),
			field(15, slices.Concat(str(1, "j"), str(2, "u"), str(3, "x"))))),
		// Body types no binary registers.
		envs(str(10, "no.such.Type"), str(10, "no.such.Type")),
		// What does not decode: a tag, a varint, a length or a group cut
		// short, a field numbered 0, a varint too long, text not UTF-8.
		{0x80},
		{0x00},
		slices.Concat(tag(2, protowire.Fixed64Type), []byte{1, 2, 3}),
		slices.Concat(tag(1, protowire.BytesType), []byte{5, 1, 2}),
		envs([]byte{0x80}),
		envs(slices.Concat(tag(1, protowire.VarintType), []byte{0x80})),
		envs(slices.Concat(tag(1, protowire.VarintType), slices.Repeat([]byte{0xff}, 11))),
		envs(slices.Concat(tag(6, protowire.BytesType), []byte{5, 'a'})),
		envs(tag(3, protowire.EndGroupType)),
		envs(tag(20, protowire.StartGroupType)),
		envs(str(6, "\xff")),
		envs(str(9, "\xff")),
		envs(str(10, "\xff")),
		envs(field(12, []byte{0x80})),
		envs(field(15, []byte{0x80})),
		envs(field(15, slices.Concat(tag(3, protowire.Fixed32Type), []byte{1}))),
		envs(field(15, slices.Concat(tag(1, protowire.BytesType), []byte{3, 'a'}))),
		envs(field(15, str(1, "\xff"))),
		envs(field(15, str(2, "\xff"))),
		// Field numbers at the largest, which decode, and past it, which do
		// not, in a frame, an envelope and a metadata entry.
		varint(protowire.MaxValidNumber, 1),
		envs(varint(protowire.MaxValidNumber, 1)),
		envs(field(15, varint(protowire.MaxValidNumber, 1))),
		protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1),
		envs(protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1)),
		envs(field(15, protowire.AppendVarint(protowire.AppendVarint(nil, uint64(protowire.MaxValidNumber+1)<<3), 1))),
		// A frame whose last envelope does not decode, after one that does.
		slices.Concat(envs(varint(1, 1)), envs(str(6, "\xff"))),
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
// dropped, read as proc.proto says (wantSent), or, if protobuf does not
// decode it or an envelope names a body type the frame lacks, none: a frame
// is dispatched whole or not at all. Read through reflection, it is what
// protobuf decodes, and what is dispatched. Each frame is parsed twice, the
// second time with what the first let go. Its envelopes, written as a
// dialer writes them, read back as they are.
// Guards I45.
func FuzzFrame(f *testing.F) {
	for _, b := range frameSeeds(f) {
		f.Add(b, uint64(0), uint64(0))
		f.Add(b, uint64(3), uint64(1<<40))
	}
	fd := (&procv1.Frame{}).ProtoReflect().Descriptor().Fields().ByNumber(1)
	f.Fuzz(func(t *testing.T, data []byte, from, self uint64) {
		var want, full procv1.Frame
		wantErr := proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(data, &want)
		fullErr := proto.Unmarshal(data, &full)
		wire := proto.Clone(&full)
		wantOK := wantErr == nil && wantSent(&want, from, self)
		fullOK := fullErr == nil && wantSent(&full, from, self)
		in := frameIn{from: from, self: self}
		for range 2 {
			if err := proto.Unmarshal(data, &in); err != nil {
				t.Fatal(err)
			}
			got, err := in.envelopes()
			if (err == nil) != wantOK {
				t.Fatalf("parsed with error %v; protobuf decodes it with %v", err, wantErr)
			}
			if err == nil && !equalEnvelopes(got, want.GetEnvelopes()) {
				t.Fatalf("parsed %v\nprotobuf decodes %v", got, want.GetEnvelopes())
			}
			if fullErr == nil && !proto.Equal(&in, wire) {
				t.Fatalf("reflection sees %v\nprotobuf decodes %v", &in.frame, wire)
			}
			in.Reset()

			if err := proto.Unmarshal(data, &in); err != nil {
				t.Fatal(err)
			}
			in.ProtoReflect().Has(fd) // read through reflection first
			got, err = in.envelopes()
			if (err == nil) != fullOK {
				t.Fatalf("read through reflection, parsed with error %v; protobuf decodes it with %v", err, fullErr)
			}
			if err == nil && !equalEnvelopes(got, full.GetEnvelopes()) {
				t.Fatalf("read through reflection, parsed %v\nprotobuf decodes %v", got, full.GetEnvelopes())
			}
			in.Reset()
		}
		if wantOK {
			roundTrip(t, &want, from, self)
		}
	})
}

// wantSent reads fr's envelopes as proc.proto says, into what their sender
// sent: false if one names a body type fr lacks.
func wantSent(fr *procv1.Frame, from, self uint64) bool {
	for _, env := range fr.GetEnvelopes() {
		if i := int(env.GetBodyTypeIndex()); i != 0 {
			if i > len(fr.GetBodyTypes()) {
				return false
			}
			env.BodyType, env.BodyTypeIndex = fr.GetBodyTypes()[i-1], 0
		}
		if env.GetKind() != procv1.Kind_KIND_REPLY {
			env.FromIncarnation ^= from
		}
		if env.GetToName() == "" {
			env.ToIncarnation ^= self
		}
	}
	return true
}

// roundTrip checks that fr's envelopes, written as a dialer of incarnation
// from writes them to self, read back as they are, in as many bytes as the
// writer sized, and in no more than frameOverhead an envelope beyond what
// protobuf encodes each in; or, if one holds a Hello, are not written.
func roundTrip(t *testing.T, fr *procv1.Frame, from, self uint64) {
	t.Helper()
	e := frameEncoder{self: from, to: self}
	size, err := e.size(fr)
	hello := slices.ContainsFunc(fr.GetEnvelopes(), func(env *procv1.Envelope) bool { return env.GetHello() != nil })
	if hello != errors.Is(err, errHello) || !hello && err != nil {
		t.Fatalf("sized with %v", err)
	}
	if hello {
		return
	}
	b := e.append(nil, fr)
	if len(b) != size {
		t.Fatalf("wrote %d bytes, sized %d", len(b), size)
	}
	bound := 0
	for _, env := range fr.GetEnvelopes() {
		bound += proto.Size(env) + frameOverhead
	}
	if len(b) > bound {
		t.Fatalf("wrote %d bytes, more than %d", len(b), bound)
	}
	in := frameIn{from: from, self: self}
	if err := proto.Unmarshal(b, &in); err != nil {
		t.Fatal(err)
	}
	if got, err := in.envelopes(); err != nil || !equalEnvelopes(got, fr.GetEnvelopes()) {
		t.Fatalf("wrote %v\nread back %v, %v", fr.GetEnvelopes(), got, err)
	}
}

func equalEnvelopes(a, b []*procv1.Envelope) bool {
	return slices.EqualFunc(a, b, func(a, b *procv1.Envelope) bool { return proto.Equal(a, b) })
}

// A frame read through reflection, as an interceptor or a stats handler
// may, is the frame that arrived, whichever read comes first, decoded once.
// One unmarshalled through reflection, by a codec of the server's own, is
// the frame that codec made.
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

	for name, write := range map[string]func(protoreflect.Message) bool{
		"Set": func(m protoreflect.Message) bool {
			l := m.NewField(fd).List()
			l.Append(protoreflect.ValueOfMessage((&procv1.Envelope{ToName: "y"}).ProtoReflect()))
			m.Set(fd, protoreflect.ValueOfList(l))
			return m.Get(fd).List().Len() == 1 && m.Get(fd).List().Get(0).Message().Interface().(*procv1.Envelope).GetToName() == "y"
		},
		"Mutable": func(m protoreflect.Message) bool {
			m.Mutable(fd).List().Append(protoreflect.ValueOfMessage((&procv1.Envelope{ToName: "y"}).ProtoReflect()))
			return m.Get(fd).List().Len() == 2
		},
		"Clear": func(m protoreflect.Message) bool {
			m.Clear(fd)
			return !m.Has(fd)
		},
		"SetUnknown": func(m protoreflect.Message) bool {
			m.SetUnknown(nil)
			return len(m.GetUnknown()) == 0
		},
	} {
		in, m := received()
		if !write(m) {
			t.Errorf("%s, written first, was undone by a read", name)
		}
		if got, err := in.envelopes(); err != nil || len(got) != m.Get(fd).List().Len() {
			t.Errorf("%s: %d envelopes dispatched, %v; reflection reads %d", name, len(got), err, m.Get(fd).List().Len())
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
	m.Clear(fd)
	if b, err := proto.Marshal(in); err != nil || proto.Size(in) != len(b) || !slices.Equal(b, varint(2, 7)) {
		t.Errorf("proto.Marshal of a frame changed through reflection: %x, %v, size %d", b, err, proto.Size(in))
	}

	in, m = received()
	m.Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { return true })
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(data, in); err != nil {
		t.Fatal(err)
	}
	if got := m.Get(fd).List().Len(); got != 2 {
		t.Errorf("a frame merged into one read before reads with %d envelopes, not 2", got)
	}
	if got, err := in.envelopes(); err != nil || len(got) != 2 {
		t.Errorf("a frame merged into one read before dispatches %d envelopes, %v; not 2", len(got), err)
	}
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal([]byte{0x80}, in); err == nil {
		t.Error("a frame that does not decode merged into one read before")
	}

	in, m = received()
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(envs(str(6, "\xff")), in); err != nil {
		t.Fatal(err)
	}
	if !m.Has(fd) {
		t.Error("a frame that does not decode read as none of it")
	}
	if got, err := in.envelopes(); err == nil || got != nil {
		t.Errorf("a frame read through reflection that does not decode dispatches %v, %v", got, err)
	}

	var empty frameIn
	if b, err := proto.Marshal(&empty); err != nil || len(b) != 0 || proto.Size(&empty) != 0 {
		t.Errorf("proto.Marshal of a frame nothing was read into: %x, %v", b, err)
	}
	proto.Merge(&empty, &procv1.Frame{})
	if got, err := empty.envelopes(); err != nil || got != nil {
		t.Errorf("an empty frame unmarshalled through reflection: %v, %v", got, err)
	}

	var known frameIn
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &known); err != nil {
		t.Fatal(err)
	}
	if got, err := known.envelopes(); err != nil || len(got) != 1 || len(known.ProtoReflect().GetUnknown()) != 0 {
		t.Errorf("a frame unmarshalled with its unknown fields dropped: %v, %v, unknown %x", got, err, known.ProtoReflect().GetUnknown())
	}

	var merged frameIn
	proto.Merge(&merged, fr)
	if !merged.ProtoReflect().Has(fd) {
		t.Error("reading a frame a codec unmarshalled through reflection emptied it")
	}
	if b, err := proto.Marshal(&merged); err != nil || proto.Size(&merged) != len(b) || !slices.Equal(b, marshal(t, fr)) {
		t.Errorf("proto.Marshal of a frame unmarshalled through reflection: %x, %v", b, err)
	}
	if got, err := merged.envelopes(); err != nil || len(got) != 1 || got[0].GetToName() != "x" {
		t.Errorf("envelopes of a frame unmarshalled through reflection: %v, %v", got, err)
	}
	if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(data, &merged); err != nil {
		t.Fatal(err)
	}
	if got, err := merged.envelopes(); err != nil || len(got) != 2 {
		t.Errorf("a frame merged into one unmarshalled through reflection dispatches %v, %v", got, err)
	}
}

// A link holds nothing of a frame it dispatched: what it read and parsed the
// frame with goes back to a pool, emptied of what the envelopes held, unless
// it is too large to keep.
func TestALinkHoldsNothingOfAFrameItDispatched(t *testing.T) {
	var f frameIn
	if err := proto.Unmarshal(envs(str(6, "x")), &f); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got, err := f.envelopes(); err != nil || len(got) != 1 {
			t.Fatalf("parsing a frame again: %d envelopes, %v", len(got), err)
		}
	}
	// A frame decoded through reflection is read as sent once, however often
	// its envelopes are asked for.
	sent := &procv1.Envelope{FromIncarnation: 3, FromId: 2, ToIncarnation: 5, ToId: 1, BodyType: "a.T"}
	decoded := frameIn{from: 3, self: 5}
	if err := proto.Unmarshal(dialed(&procv1.Frame{Envelopes: []*procv1.Envelope{sent}}, &decoded), &decoded); err != nil {
		t.Fatal(err)
	}
	decoded.ProtoReflect().Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool { return true })
	for range 2 {
		if got, err := decoded.envelopes(); err != nil || !equalEnvelopes(got, []*procv1.Envelope{sent}) {
			t.Fatalf("reading a decoded frame again: %v, %v", got, err)
		}
	}
	f.Reset()
	if f.bufs != nil {
		t.Error("Reset kept what the frame was read with")
	}
	proto.Merge(&f, &procv1.Frame{Envelopes: []*procv1.Envelope{{ToName: "y"}}})
	if got, err := f.envelopes(); err != nil || len(got) != 1 || got[0].GetToName() != "y" {
		t.Errorf("a frame merged through reflection after Reset: %v, %v", got, err)
	}

	for _, c := range []struct {
		bytes, envelopes, types int
		pooled                  bool
	}{
		{poolBytes, poolEnvelopes, poolEnvelopes, true},
		{poolBytes + 1, 0, 0, false},
		{0, poolEnvelopes + 1, 0, false},
		{0, 0, poolEnvelopes + 1, false},
	} {
		b := frameBufs{buf: make([]byte, 0, c.bytes), envs: make([]procv1.Envelope, c.envelopes), types: make([]string, c.types)}
		if b.release() != c.pooled {
			t.Errorf("%d bytes, %d envelopes and %d body types: pooled %t", c.bytes, c.envelopes, c.types, !c.pooled)
		}
	}
	// What append grew past them for a frame within them, the pool keeps.
	grown := frameBufs{envs: make([]procv1.Envelope, poolEnvelopes, 2*poolEnvelopes), types: make([]string, 1, 2*poolEnvelopes)}
	if !grown.release() {
		t.Error("a frame of as many envelopes as the pool keeps was not kept")
	}

	large := frameBufs{buf: make([]byte, 0, poolBytes+1), envs: []procv1.Envelope{{ToName: "x"}}, types: []string{"a.T"}}
	large.ptrs = []*procv1.Envelope{&large.envs[0]}
	large.release()
	if large.envs[0].GetToName() != "" || large.ptrs[0] != nil || large.types[0] != "" {
		t.Error("what a frame was read with holds its envelopes once let go")
	}
}

// A body type registered in this binary costs a link one string, however
// many envelopes name it; one that is not is not kept.
func TestABodyTypeRegisteredHereIsOneString(t *testing.T) {
	var f frameIn
	registered := []byte("braid.proc.v1.Hello")
	if _, err := f.typeName(registered); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(10, func() { _, _ = f.typeName(registered) }); allocs != 0 {
		t.Errorf("a registered type's name allocated %v times", allocs)
	}
	if _, err := f.typeName([]byte("no.such.Type")); err != nil {
		t.Fatal(err)
	}
	if len(f.types) != 1 {
		t.Errorf("kept %d names, not the one registered type's", len(f.types))
	}
	if _, err := f.typeName([]byte("\xff")); !errors.Is(err, errNotUTF8) {
		t.Errorf("a name not UTF-8: %v", err)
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
	fr := &procv1.Frame{}
	for _, b := range bodies {
		env := wire(procv1.Kind_KIND_SEND, PID{Node: "b", Incarnation: 1, ID: 7}, e.p.pid, "")
		if err := encodeBody(env, &procv1.Hello{Node: b}); err != nil {
			t.Fatal(err)
		}
		fr.Envelopes = append(fr.Envelopes, env)
	}
	return fr
}

// received is what process 5's mailbox holds, a body each.
func (e readerEnv) received() []string {
	var got []string
	for it, ok := e.p.mbox.tryPop(); ok; it, ok = e.p.mbox.tryPop() {
		got = append(got, it.body.(*procv1.Hello).GetNode())
	}
	return got
}

// A link reads the frames its server's codec decodes, whether the codec
// unmarshals through protobuf's methods, as gRPC's does, through reflection,
// or by merging each frame into the one before.
func TestALinkReadsFramesHoweverItsServersCodecDecodesThem(t *testing.T) {
	for name, decode := range map[string]func(*procv1.Frame, proto.Message) error{
		"methods": grpcDecode,
		"reflection": func(fr *procv1.Frame, m proto.Message) error {
			var w procv1.Frame
			if err := proto.Unmarshal(dialed(fr, m), &w); err != nil {
				return err
			}
			proto.Reset(m)
			proto.Merge(m, &w)
			return nil
		},
		"merging": func(fr *procv1.Frame, m proto.Message) error {
			return proto.UnmarshalOptions{Merge: true}.Unmarshal(dialed(fr, m), m)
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
}

// A frame that does not decode ends its link, and none of its envelopes is
// dispatched, not even those before the one that does not decode.
// Guards I45.
func TestAFrameThatDoesNotDecodeIsNotDispatched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		frames := 0
		var bad *frameIn
		e := newReaderEnv(t, func(fr *procv1.Frame, m proto.Message) error {
			b := dialed(fr, m)
			if frames++; frames == 2 {
				b = append(b, envs(str(6, "\xff"))...)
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
