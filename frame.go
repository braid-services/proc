package proc

import (
	"cmp"
	"errors"
	"sync"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/runtime/protoiface"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// frameIn is the Frame an inbound link reads each frame into: unmarshalled
// through protobuf's methods, its bytes, which envelopes parses; read or
// changed through reflection, the Frame they decode into (see
// docs/DESIGN.md).
type frameIn struct {
	raw      bool  // bufs.buf holds the frame as it arrived
	decoded  bool  // frame holds it, as reflection reads and changes it
	resolved bool  // frame's envelopes are as sent (see asSent)
	err      error // why the frame does not decode
	frame    procv1.Frame
	bufs     *frameBufs        // while a frame is read
	types    map[string]string // the body types registered here, by name

	from, self uint64 // the incarnations of the link's ends: its dialer's and this node's
}

// frameBufs are what a link reads a frame with: its bytes, and the envelopes
// parsed from them, each body aliasing the bytes, with its body types.
type frameBufs struct {
	buf   []byte
	envs  []procv1.Envelope
	ptrs  []*procv1.Envelope
	types []string
}

// framePool holds the frameBufs no link is reading a frame with, which the
// collector may take: an idle link holds none.
var framePool sync.Pool

// frameBufs grown past this, in bytes or in envelopes or body types, go to
// the collector, not the pool.
const (
	poolBytes     = 4 << 20
	poolEnvelopes = 1 << 14
)

var (
	errNotUTF8     = errors.New("proc: a frame's text is not UTF-8")
	errFieldNumber = errors.New("proc: a frame's field number is past the largest")
	errTypeIndex   = errors.New("proc: a frame's body type index is past its body types")
)

func (f *frameIn) ProtoReflect() protoreflect.Message {
	return frameMessage{f.frame.ProtoReflect(), f}
}

// Reset empties f, letting go of what it read and parsed.
func (f *frameIn) Reset() {
	f.raw, f.decoded, f.resolved, f.err = false, false, false, nil
	f.frame.Reset()
	if b := f.bufs; b != nil {
		f.bufs = nil
		b.release()
	}
}

func takeBufs() *frameBufs {
	if b, ok := framePool.Get().(*frameBufs); ok {
		return b
	}
	return new(frameBufs)
}

// release empties b and reports whether it went back to the pool, which it
// does unless it grew too large to keep.
func (b *frameBufs) release() bool {
	clear(b.envs) // the strings, maps and bodies they hold
	clear(b.ptrs)
	clear(b.types)
	if cap(b.buf) > poolBytes || cap(b.envs) > poolEnvelopes || cap(b.types) > poolEnvelopes {
		return false
	}
	b.buf, b.envs, b.ptrs, b.types = b.buf[:0], b.envs[:0], b.ptrs[:0], b.types[:0]
	framePool.Put(b)
	return true
}

// frameMessage is a frameIn seen through reflection: f.frame, decoded
// from the frame's bytes once something reads or changes it.
type frameMessage struct {
	protoreflect.Message
	f *frameIn
}

var frameMethods = protoiface.Methods{
	Size:             sizeFrame,
	Marshal:          marshalFrame,
	Unmarshal:        unmarshalFrame,
	CheckInitialized: initializedFrame,
}

// unmarshalFrame keeps a frame's bytes, after those of any it merges into,
// as protobuf merges frames.
func unmarshalFrame(in protoiface.UnmarshalInput) (protoiface.UnmarshalOutput, error) {
	f := in.Message.(frameMessage).f
	if f.decoded { // merged into what reflection reads
		err := proto.UnmarshalOptions{Merge: true}.Unmarshal(in.Buf, &f.frame)
		return protoiface.UnmarshalOutput{Flags: protoiface.UnmarshalInitialized}, err
	}
	if f.bufs == nil {
		f.bufs = takeBufs()
	}
	f.bufs.buf, f.raw = append(f.bufs.buf, in.Buf...), true
	return protoiface.UnmarshalOutput{Flags: protoiface.UnmarshalInitialized}, nil
}

// sizeFrame measures the frame's bytes as they arrived, unless it was
// decoded since.
func sizeFrame(in protoiface.SizeInput) protoiface.SizeOutput {
	f := in.Message.(frameMessage).f
	if f.raw && !f.decoded {
		return protoiface.SizeOutput{Size: len(f.bufs.buf)}
	}
	return protoiface.SizeOutput{Size: proto.Size(&f.frame)}
}

// marshalFrame writes the frame's bytes as they arrived, unless it was
// decoded since.
func marshalFrame(in protoiface.MarshalInput) (protoiface.MarshalOutput, error) {
	f := in.Message.(frameMessage).f
	if f.raw && !f.decoded {
		return protoiface.MarshalOutput{Buf: append(in.Buf, f.bufs.buf...)}, nil
	}
	b, err := proto.MarshalOptions{}.MarshalAppend(in.Buf, &f.frame)
	return protoiface.MarshalOutput{Buf: b}, err
}

// initializedFrame reports a frame initialized: proto3 has no required
// fields.
func initializedFrame(protoiface.CheckInitializedInput) (protoiface.CheckInitializedOutput, error) {
	return protoiface.CheckInitializedOutput{}, nil
}

func (m frameMessage) Interface() protoreflect.ProtoMessage { return m.f }
func (frameMessage) ProtoMethods() *protoiface.Methods      { return &frameMethods }

func (m frameMessage) Range(f func(protoreflect.FieldDescriptor, protoreflect.Value) bool) {
	m.f.decode()
	m.Message.Range(f)
}

func (m frameMessage) Has(fd protoreflect.FieldDescriptor) bool {
	m.f.decode()
	return m.Message.Has(fd)
}

func (m frameMessage) Get(fd protoreflect.FieldDescriptor) protoreflect.Value {
	m.f.decode()
	return m.Message.Get(fd)
}

func (m frameMessage) GetUnknown() protoreflect.RawFields {
	m.f.decode()
	return m.Message.GetUnknown()
}

func (m frameMessage) Set(fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	m.f.decode()
	m.Message.Set(fd, v)
}

func (m frameMessage) Mutable(fd protoreflect.FieldDescriptor) protoreflect.Value {
	m.f.decode()
	return m.Message.Mutable(fd)
}

func (m frameMessage) Clear(fd protoreflect.FieldDescriptor) {
	m.f.decode()
	m.Message.Clear(fd)
}

func (m frameMessage) SetUnknown(raw protoreflect.RawFields) {
	m.f.decode()
	m.Message.SetUnknown(raw)
}

// decode makes frame what is dispatched, filled from the frame's bytes if
// it arrived as bytes. A frame that does not decode reads as what of it
// did; envelopes refuses it.
func (f *frameIn) decode() {
	if !f.decoded {
		f.decoded = true
		if f.raw {
			f.err = proto.Unmarshal(f.bufs.buf, &f.frame)
		}
	}
}

// envelopes are the frame's, in order and as sent, or an error and none of
// them if it does not decode as a Frame or names a body type it lacks: a
// frame is dispatched whole or not at all. They and their bodies are good
// until Reset, and f takes no other frame till then.
func (f *frameIn) envelopes() ([]*procv1.Envelope, error) {
	if f.decoded || !f.raw {
		if f.err == nil && !f.resolved {
			f.resolved = true
			f.err = f.asSent(f.frame.GetEnvelopes(), f.frame.GetBodyTypes())
		}
		if f.err != nil {
			return nil, f.err
		}
		return f.frame.GetEnvelopes(), nil
	}
	fb := f.bufs
	fb.envs, fb.ptrs, fb.types = fb.envs[:0], fb.ptrs[:0], fb.types[:0]
	for b := fb.buf; len(b) > 0; {
		num, typ, n, err := consumeTag(b)
		if err != nil {
			return nil, err
		}
		b = b[n:]
		if typ != protowire.BytesType || num != 1 && num != 2 { // unknown
			n = protowire.ConsumeFieldValue(num, typ, b)
			if err := parseError(n); err != nil {
				return nil, err
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(b)
		if err := parseError(n); err != nil {
			return nil, err
		}
		b = b[n:]
		if num == 2 {
			t, err := f.typeName(v)
			if err != nil {
				return nil, err
			}
			fb.types = append(fb.types, t)
			continue
		}
		fb.envs = append(fb.envs, procv1.Envelope{})
		if err := f.parseEnvelope(v, &fb.envs[len(fb.envs)-1]); err != nil {
			return nil, err
		}
	}
	for i := range fb.envs {
		fb.ptrs = append(fb.ptrs, &fb.envs[i])
	}
	if err := f.asSent(fb.ptrs, fb.types); err != nil {
		return nil, err
	}
	return fb.ptrs, nil
}

// asSent turns envs from the wire's form into what their sender sent: each
// body type named by its index into types, and each incarnation XORed back
// (see xorIncarnation).
func (f *frameIn) asSent(envs []*procv1.Envelope, types []string) error {
	for _, env := range envs {
		if i := env.GetBodyTypeIndex(); i != 0 {
			if uint(i) > uint(len(types)) {
				return errTypeIndex
			}
			env.BodyType, env.BodyTypeIndex = types[i-1], 0
		}
		env.FromIncarnation = xorIncarnation(env.GetFromIncarnation(), env.GetFromId(), f.from)
		env.ToIncarnation = xorIncarnation(env.GetToIncarnation(), env.GetToId(), f.self)
	}
	return nil
}

// parseEnvelope decodes b into env as proto.Unmarshal does, unknown fields
// dropped, but with env.Body aliasing b and a registered body type's name
// shared.
func (f *frameIn) parseEnvelope(b []byte, env *procv1.Envelope) error {
	for len(b) > 0 {
		num, typ, n, err := consumeTag(b)
		if err != nil {
			return err
		}
		b = b[n:]
		var set error
		switch typ {
		case protowire.VarintType:
			var v uint64
			v, n = protowire.ConsumeVarint(b)
			setVarint(env, num, v)
		case protowire.BytesType:
			var v []byte
			v, n = protowire.ConsumeBytes(b)
			set = f.setBytes(env, num, v)
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
		}
		if err := cmp.Or(parseError(n), set); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// consumeTag is protowire.ConsumeTag, refusing as protobuf does a field
// number past the largest.
func consumeTag(b []byte) (protowire.Number, protowire.Type, int, error) {
	num, typ, n := protowire.ConsumeTag(b)
	if err := parseError(n); err != nil {
		return 0, 0, 0, err
	}
	if !num.IsValid() {
		return 0, 0, 0, errFieldNumber
	}
	return num, typ, n, nil
}

// parseError is the error a protowire Consume function reports by
// returning n, or nil if it consumed n bytes.
func parseError(n int) error {
	if n < 0 { //nomutant:conditionals-boundary a protowire Consume function never consumes 0 bytes
		return protowire.ParseError(n)
	}
	return nil
}

// setVarint sets env's varint field num, truncated to its type as protobuf
// does. A field it does not know is unknown, and dropped.
func setVarint(env *procv1.Envelope, num protowire.Number, v uint64) {
	switch num {
	case 1:
		env.Kind = procv1.Kind(v)
	case 2:
		env.FromIncarnation = v
	case 3:
		env.FromId = v
	case 4:
		env.ToIncarnation = v
	case 5:
		env.ToId = v
	case 7:
		env.Ref = v
	case 8:
		env.Status = procv1.Status(v)
	case 13:
		env.TimeoutNanos = int64(v)
	case 14:
		env.BodyTypeIndex = uint32(v)
	}
}

// setBytes sets env's length-delimited field num, a message one merged as
// protobuf does. A field it does not know is unknown, and dropped.
func (f *frameIn) setBytes(env *procv1.Envelope, num protowire.Number, v []byte) (err error) {
	switch num {
	case 6:
		env.ToName, err = text(v)
	case 9:
		env.Reason, err = text(v)
	case 10:
		env.BodyType, err = f.typeName(v)
	case 11:
		env.Body = v[:len(v):len(v)] // an append copies it
	case 12:
		if env.Hello == nil {
			env.Hello = new(procv1.Hello)
		}
		err = proto.UnmarshalOptions{Merge: true, DiscardUnknown: true}.Unmarshal(v, env.Hello)
	case 15:
		err = setMetadata(env, v)
	}
	return err
}

// setMetadata puts the map entry b in env.Metadata; a key or a value it
// lacks is empty.
func setMetadata(env *procv1.Envelope, b []byte) error {
	var k, v string
	for len(b) > 0 {
		num, typ, n, err := consumeTag(b)
		if err != nil {
			return err
		}
		b = b[n:]
		if num > 2 || typ != protowire.BytesType { // unknown
			n = protowire.ConsumeFieldValue(num, typ, b)
			if err := parseError(n); err != nil {
				return err
			}
			b = b[n:]
			continue
		}
		s, n := protowire.ConsumeBytes(b)
		t, err := text(s)
		if err := cmp.Or(parseError(n), err); err != nil {
			return err
		}
		b = b[n:]
		if num == 1 {
			k = t
		} else {
			v = t
		}
	}
	if env.Metadata == nil {
		env.Metadata = map[string]string{}
	}
	env.Metadata[k] = v
	return nil
}

func text(b []byte) (string, error) {
	if !utf8.Valid(b) {
		return "", errNotUTF8
	}
	return string(b), nil
}

// typeName is b as a body type's name: for a type registered in this
// binary, the same string each time rather than a new one.
func (f *frameIn) typeName(b []byte) (string, error) {
	if s, ok := f.types[string(b)]; ok {
		return s, nil
	}
	s, err := text(b)
	if err != nil {
		return "", err
	}
	if _, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(s)); err == nil {
		if f.types == nil {
			f.types = map[string]string{}
		}
		f.types[s] = s
	}
	return s, nil
}
