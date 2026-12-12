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

// frameIn is the Frame an inbound link reads each frame into. Unmarshalled
// through protobuf's methods, as gRPC's codec does, it keeps the frame's
// bytes, which envelopes parses and the link dispatches. Read through
// reflection, as an interceptor or a stats handler may, it is those bytes
// decoded into a Frame, once; what reflection changes is not dispatched
// (see docs/DESIGN.md).
type frameIn struct {
	raw     bool // bufs.buf holds the frame as it arrived
	decoded bool // frame holds bufs.buf decoded, for reflection
	discard bool // what reflection reads drops unknown fields, as the unmarshal asked
	frame   procv1.Frame
	bufs    *frameBufs          // while a frame is read
	types   map[string]bodyType // the body types registered here, by name

	from, self uint64 // the incarnations of the link's ends: its dialer's and this node's
}

// frameBufs are what a link reads a frame with: its bytes, and the envelopes
// parsed from them, each body aliasing the bytes, with its body types, and
// each envelope's body's type where this binary registers it.
type frameBufs struct {
	buf   []byte
	envs  []procv1.Envelope
	ptrs  []*procv1.Envelope
	types []bodyType
	mts   []protoreflect.MessageType
}

// bodyType is a body type's name, and its type if this binary registers it.
type bodyType struct {
	name string
	mt   protoreflect.MessageType
}

// framePool holds the frameBufs no link is reading a frame with, which the
// collector may take: an idle link holds none.
var framePool sync.Pool

// frameBufs grown past poolBytes, or that held more than poolEnvelopes
// envelopes or body types, go to the collector, not the pool. The writer
// puts no more envelopes in a frame.
const (
	poolBytes     = 4 << 20
	poolEnvelopes = 1 << 14
)

var (
	errNotUTF8     = errors.New("proc: a frame's text is not UTF-8")
	errFieldNumber = errors.New("proc: a frame's field number is past the largest")
	errTypeIndex   = errors.New("proc: a frame's body type index is past its body types")
	errNotRaw      = errors.New("proc: a frame was not unmarshalled through its protobuf methods, as gRPC's codec does")
)

func (f *frameIn) ProtoReflect() protoreflect.Message {
	return frameMessage{f.frame.ProtoReflect(), f}
}

// Reset empties f, letting go of what it read and parsed.
func (f *frameIn) Reset() {
	f.raw, f.decoded, f.discard = false, false, false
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
	clear(b.mts)
	if cap(b.buf) > poolBytes || len(b.envs) > poolEnvelopes || len(b.types) > poolEnvelopes {
		return false
	}
	b.buf, b.envs, b.ptrs, b.types, b.mts = b.buf[:0], b.envs[:0], b.ptrs[:0], b.types[:0], b.mts[:0]
	framePool.Put(b)
	return true
}

// frameMessage is a frameIn seen through reflection: f.frame, decoded
// from the frame's bytes once something reads it.
type frameMessage struct {
	protoreflect.Message
	f *frameIn
}

var frameMethods = protoiface.Methods{
	Flags:            protoiface.SupportUnmarshalDiscardUnknown,
	Size:             sizeFrame,
	Marshal:          marshalFrame,
	Unmarshal:        unmarshalFrame,
	CheckInitialized: initializedFrame,
}

// unmarshalFrame keeps a frame's bytes, after those of any it merges into,
// as protobuf merges frames.
func unmarshalFrame(in protoiface.UnmarshalInput) (protoiface.UnmarshalOutput, error) {
	f := in.Message.(frameMessage).f
	if f.bufs == nil {
		f.bufs = takeBufs()
	}
	f.bufs.buf, f.raw, f.decoded = append(f.bufs.buf, in.Buf...), true, false
	f.discard = in.Flags&protoiface.UnmarshalDiscardUnknown != 0
	return protoiface.UnmarshalOutput{Flags: protoiface.UnmarshalInitialized}, nil
}

// sizeFrame measures the frame's bytes as they arrived.
func sizeFrame(in protoiface.SizeInput) protoiface.SizeOutput {
	f := in.Message.(frameMessage).f
	if f.raw {
		return protoiface.SizeOutput{Size: len(f.bufs.buf)}
	}
	return protoiface.SizeOutput{Size: proto.Size(&f.frame)}
}

// marshalFrame writes the frame's bytes as they arrived.
func marshalFrame(in protoiface.MarshalInput) (protoiface.MarshalOutput, error) {
	f := in.Message.(frameMessage).f
	if f.raw {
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

// decode fills frame from the frame's bytes, once, for reflection to read.
// A frame that does not decode reads as what of it did; envelopes refuses
// it.
func (f *frameIn) decode() {
	if f.raw && !f.decoded {
		f.decoded = true
		_ = proto.UnmarshalOptions{DiscardUnknown: f.discard}.Unmarshal(f.bufs.buf, &f.frame)
	}
}

// envelopes are the frame's, parsed from its bytes, in order and as sent,
// with the type of each one's body, nil where its table of body types does
// not resolve it (see dispatch); or an error and none of them if it does
// not decode as a Frame, names a body type it lacks, or did not arrive as
// bytes: a frame is dispatched whole or not at all. They and their bodies
// are good until Reset, and f takes no other frame till then.
func (f *frameIn) envelopes() ([]*procv1.Envelope, []protoreflect.MessageType, error) {
	if !f.raw {
		return nil, nil, errNotRaw
	}
	fb := f.bufs
	fb.envs, fb.ptrs, fb.types, fb.mts = fb.envs[:0], fb.ptrs[:0], fb.types[:0], fb.mts[:0]
	for b := fb.buf; len(b) > 0; {
		num, typ, n, err := consumeTag(b)
		if err != nil {
			return nil, nil, err
		}
		b = b[n:]
		if typ != protowire.BytesType || num != 1 && num != 2 { // unknown
			n = protowire.ConsumeFieldValue(num, typ, b)
			if err := parseError(n); err != nil {
				return nil, nil, err
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(b)
		if err := parseError(n); err != nil {
			return nil, nil, err
		}
		b = b[n:]
		if num == 2 {
			t, err := f.bodyType(v)
			if err != nil {
				return nil, nil, err
			}
			fb.types = append(fb.types, t)
			continue
		}
		fb.envs = append(fb.envs, procv1.Envelope{})
		if err := f.parseEnvelope(v, &fb.envs[len(fb.envs)-1]); err != nil {
			return nil, nil, err
		}
	}
	for i := range fb.envs {
		fb.ptrs = append(fb.ptrs, &fb.envs[i])
	}
	if err := f.asSent(fb); err != nil {
		return nil, nil, err
	}
	return fb.ptrs, fb.mts, nil
}

// asSent turns fb's envelopes from the wire's form into what their sender
// sent: each body type named by its index into fb.types, whose type it
// notes in fb.mts, and each incarnation XORed back (wireFrom, wireTo).
func (f *frameIn) asSent(fb *frameBufs) error {
	for _, env := range fb.ptrs {
		var mt protoreflect.MessageType
		if i := env.GetBodyTypeIndex(); i != 0 {
			if uint(i) > uint(len(fb.types)) {
				return errTypeIndex
			}
			t := fb.types[i-1]
			env.BodyType, env.BodyTypeIndex, mt = t.name, 0, t.mt
		}
		fb.mts = append(fb.mts, mt)
		env.FromIncarnation, env.ToIncarnation = wireFrom(env, f.from), wireTo(env, f.self)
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
		var t bodyType
		t, err = f.bodyType(v)
		env.BodyType = t.name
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

// bodyType is the body type b names: for a type registered in this binary,
// the same name each time rather than a new one, and the type, looked up
// once per link.
func (f *frameIn) bodyType(b []byte) (bodyType, error) {
	if t, ok := f.types[string(b)]; ok {
		return t, nil
	}
	s, err := text(b)
	if err != nil {
		return bodyType{}, err
	}
	t := bodyType{name: s}
	if mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(s)); err == nil {
		if f.types == nil {
			f.types = map[string]bodyType{}
		}
		t.mt = mt
		f.types[s] = t
	}
	return t, nil
}
