package proc

import (
	"cmp"
	"errors"
	"sync"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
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
	bufs    *frameBufs // while a frame is read

	// types are the body types the link's frames have named so far, which
	// envelopes number from 1, and typeBytes what they hold (maxTypeBytes).
	types     []bodyType
	typeBytes int
}

// frameBufs are what a link reads a frame with: its bytes, and the envelopes
// parsed from them, each body aliasing the bytes, with the type of each
// one's body.
type frameBufs struct {
	buf    []byte
	envs   []procv1.Envelope
	ptrs   []*procv1.Envelope
	bodies []bodyType
}

// framePool holds the frameBufs no link is reading a frame with, which the
// collector may take: an idle link holds none.
var framePool sync.Pool

// frameBufs grown past poolBytes, or that held more than poolEnvelopes
// envelopes, go to the collector, not the pool. The writer puts no more
// envelopes in a frame.
const (
	poolBytes     = 4 << 20
	poolEnvelopes = 1 << 14
)

// maxTypeBytes bounds what a link keeps of the body types its peer names,
// each its name and typeOverhead bytes: tens of thousands of types, where a
// program sends as many as it has.
const (
	maxTypeBytes = 4 << 20
	typeOverhead = 32
)

var (
	errNotUTF8     = errors.New("proc: a frame's text is not UTF-8")
	errFieldNumber = errors.New("proc: a frame's field number is past the largest")
	errTypeIndex   = errors.New("proc: a frame's body type is of a number the link has not given")
	errTypeBytes   = errors.New("proc: a link's frames name more body types than it may carry")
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
	clear(b.bodies)
	if cap(b.buf) > poolBytes || len(b.envs) > poolEnvelopes {
		return false
	}
	b.buf, b.envs, b.ptrs, b.bodies = b.buf[:0], b.envs[:0], b.ptrs[:0], b.bodies[:0]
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

// envelopes are the frame's, parsed from its bytes, in order, with the type
// of each one's body; or an error and none of them if it does not decode as
// a Frame, gives a body a type of no number so far, or did not arrive as
// bytes: a frame is dispatched whole or not at all, and the link ends with
// one that is not. They and their bodies are good until Reset, and f takes
// no other frame till then.
func (f *frameIn) envelopes() ([]*procv1.Envelope, []bodyType, error) {
	if !f.raw {
		return nil, nil, errNotRaw
	}
	fb := f.bufs
	fb.envs, fb.ptrs, fb.bodies = fb.envs[:0], fb.ptrs[:0], fb.bodies[:0]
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
			if err := f.addType(v); err != nil {
				return nil, nil, err
			}
			continue
		}
		fb.envs = append(fb.envs, procv1.Envelope{})
		if err := parseEnvelope(v, &fb.envs[len(fb.envs)-1]); err != nil {
			return nil, nil, err
		}
	}
	for i := range fb.envs {
		env := &fb.envs[i]
		var t bodyType
		if typ := env.GetBodyType(); typ != 0 {
			if uint(typ) > uint(len(f.types)) {
				return nil, nil, errTypeIndex
			}
			if t = f.types[typ-1]; t.mt == nil { // new, or not registered here so far
				t = bodyTypeOf(t.name)
				f.types[typ-1] = t
			}
		}
		fb.ptrs, fb.bodies = append(fb.ptrs, env), append(fb.bodies, t)
	}
	return fb.ptrs, fb.bodies, nil
}

// addType gives the body type name names the link's next number.
func (f *frameIn) addType(name []byte) error {
	if f.typeBytes += len(name) + typeOverhead; f.typeBytes > maxTypeBytes {
		return errTypeBytes
	}
	s, err := text(name)
	if err != nil {
		return err
	}
	f.types = append(f.types, bodyType{name: s})
	return nil
}

// parseEnvelope decodes b into env as proto.Unmarshal does, unknown fields
// dropped, but with env.Body aliasing b.
func parseEnvelope(b []byte, env *procv1.Envelope) error {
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
			set = setBytes(env, num, v)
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
		env.Status = procv1.Status(v)
	case 3:
		env.FromId = v
	case 4:
		env.ToId = v
	case 6:
		env.Ref = v
	case 8:
		env.BodyType = uint32(v)
	case 10:
		env.TimeoutNanos = int64(v)
	}
}

// setBytes sets env's length-delimited field num. A field it does not know
// is unknown, and dropped.
func setBytes(env *procv1.Envelope, num protowire.Number, v []byte) (err error) {
	switch num {
	case 5:
		env.ToName, err = text(v)
	case 7:
		env.Reason, err = text(v)
	case 9:
		env.Body = v[:len(v):len(v)] // an append copies it
	case 11:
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
