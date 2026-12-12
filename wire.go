package proc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// maxText is how long a process name may be, and the part of a reason sent
// to a peer that is kept (see wireText).
const maxText = 16 << 10

// minMessageSize is the least Config.MaxMessageSize, which an envelope with
// a name of maxText and a reason of twice that fits well within.
const minMessageSize = 64 << 10

// unixNanos is a deadline in unix nanoseconds, held to what an int64 can
// say: one past the year 2262 becomes the latest, which is as good as none
// and, unlike an overflow, still in the future.
func unixNanos(t time.Time) int64 {
	if t.After(latest) {
		return math.MaxInt64
	}
	return t.UnixNano()
}

var latest = time.Unix(0, math.MaxInt64)

// outEnv is an envelope on its way to a peer, and its body's type, which the
// frame it goes in names for it (see frameEncoder).
type outEnv struct {
	procv1.Envelope
	bodyType string // its full name; "" with no body
}

// wire starts an envelope from a process of this node to one of the node it
// is sent to; the node names are the link's, not the envelope's.
func wire(kind procv1.Kind, from, to PID, name string) *outEnv {
	return &outEnv{Envelope: procv1.Envelope{
		Kind:            kind,
		FromIncarnation: from.Incarnation, FromId: from.ID,
		ToIncarnation: to.Incarnation, ToId: to.ID, ToName: wireName(name),
	}}
}

// validName reports whether a process name can travel to a peer: valid
// UTF-8, which protobuf needs of a string, and at most maxText bytes.
// WithName refuses any other.
func validName(name string) bool { return len(name) <= maxText && utf8.ValidString(name) }

// validNode reports whether a node name can travel in the handshake's
// metadata: printable ASCII, which is all gRPC takes there, with no space
// at either end, which HTTP/2 forbids, and at most maxText bytes. NewNode
// refuses any other, so no node holds it.
func validNode(name string) bool {
	return len(name) <= maxText && strings.TrimSpace(name) == name &&
		!strings.ContainsFunc(name, func(r rune) bool { return r < ' ' || r > '~' })
}

// validMetadata reports whether each key and value of md is a valid name.
func validMetadata(md map[string]string) bool {
	for k, v := range md {
		if !validName(k) || !validName(v) {
			return false
		}
	}
	return true
}

// wireName is name as a peer is sent it: as it is, or, for one that cannot
// travel and so no process holds, "", which with no PID is no process, so
// the peer answers as for one that does not exist.
func wireName(name string) string {
	if !validName(name) {
		return ""
	}
	return name
}

// wireText is an exit reason or an error's text as a peer is sent it: valid
// UTF-8, and at most twice maxText bytes (its first maxText, each run of
// invalid bytes there made a three-byte U+FFFD), so that no answer outgrows
// a frame for it.
func wireText(s string) string {
	if len(s) > maxText { //nomutant:conditionals-boundary s[:maxText] of a string maxText long is the string
		s = s[:maxText]
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

// encode puts m in env, a message or a call to a peer, or a reply, and
// checks that the peer can be sent it: its metadata UTF-8, and its size
// (see fits).
func (n *Node) encode(env *outEnv, m proto.Message) error {
	if err := encodeBody(env, m); err != nil {
		return err
	}
	md, err := metadataSize(env.GetMetadata())
	if err != nil {
		return err
	}
	return n.fits(env, md)
}

// metadataSize is what md takes in an envelope, or an error if a key or
// value is not UTF-8, which the peer would not read.
func metadataSize(md map[string]string) (int, error) {
	if len(md) == 0 {
		return 0, nil
	}
	size := 0
	for k, v := range md {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return 0, fmt.Errorf("proc: encode: metadata %q is not valid UTF-8", k)
		}
		size += 1 + protowire.SizeBytes(2+protowire.SizeBytes(len(k))+protowire.SizeBytes(len(v)))
	}
	return size, nil
}

// fits fails an envelope larger than a peer's server takes, which would end
// the link it went on; md is its metadata's size. Its body's type counts as
// a frame of it alone names it. sizeBound settles all but an envelope near
// the limit, which proto.Size does.
func (n *Node) fits(env *outEnv, md int) error {
	limit := n.cfg.MaxMessageSize - frameOverhead
	if sizeBound(env, md) <= limit { //nomutant:conditionals-boundary at the bound, proto.Size settles it the same
		return nil
	}
	if size := proto.Size(&env.Envelope) + bytesField(len(env.bodyType)); size > limit {
		return fmt.Errorf("%w: %d bytes encoded, Config.MaxMessageSize allows %d", ErrTooLarge, size, limit)
	}
	return nil
}

// scalarSlack is what an envelope's nine scalar fields take at most: a
// byte of tag and ten of varint each.
const scalarSlack = 9 * (1 + binary.MaxVarintLen64)

// sizeBound is at least what fits measures of env, which has no unknown
// fields, as every one wire builds, given md, its metadata's size: its text
// and bytes as protobuf encodes them, empty or not, each tag one byte as its
// field number is under 16, and scalarSlack for the rest.
func sizeBound(env *outEnv, md int) int {
	size := scalarSlack + md
	for _, s := range []string{env.GetToName(), env.GetReason(), env.bodyType} {
		size += 1 + protowire.SizeBytes(len(s))
	}
	return size + 1 + protowire.SizeBytes(len(env.GetBody()))
}

// frameCodec is the dialer's codec of a link's stream. A Frame of the
// envelopes its encoder built a frame of last it writes as enc sized them,
// as the wire has it (see proc.proto). It refuses one given another list of
// envelopes, or more, by a stream interceptor, an envelope of another size
// or body type than enc gave it, or body types of another size. Anything
// else, such as what the stream reads, the Hello, goes through gRPC's codec.
type frameCodec struct{ enc *frameEncoder }

func (frameCodec) Name() string { return grpcproto.Name }

func (frameCodec) Unmarshal(data mem.BufferSlice, v any) error {
	return encoding.GetCodecV2(grpcproto.Name).Unmarshal(data, v)
}

func (c frameCodec) Marshal(v any) (mem.BufferSlice, error) {
	f, ok := v.(*procv1.Frame)
	if !ok { // a stream interceptor's own message
		return encoding.GetCodecV2(grpcproto.Name).Marshal(v)
	}
	if envs := f.GetEnvelopes(); len(envs) == 0 || len(envs) != len(c.enc.batch) || &envs[0] != &c.enc.batch[0] {
		return nil, errFrameChanged
	}
	size := c.enc.size
	if mem.IsBelowBufferPoolingThreshold(size) {
		b, err := c.enc.append(make([]byte, 0, size), f)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}
	pool := mem.DefaultBufferPool()
	buf := pool.Get(size)
	b, err := c.enc.append((*buf)[:0], f)
	if err != nil { // the link ends, and the collector takes buf
		return nil, err
	}
	*buf = b
	return mem.BufferSlice{mem.NewBuffer(buf, pool)}, nil
}

// frameEncoder writes the frames of one link's writer: each body type once,
// in the frame's body_types, and incarnations XORed with those of the
// link's ends (wireFrom, wireTo). It writes envelopes as encode and wire
// built them, their text UTF-8, so the peer reads them.
type frameEncoder struct {
	self, to uint64 // the dialer's incarnation, and its peer's from the Hello
	// types is the last frame's body_types. Frames share its array, and may
	// be read still, so the next one changes it only once it is its own.
	types []string
	own   bool
	index map[string]uint32  // each of types' place in it, from 1
	envs  []encodedEnv       // batch's, in order
	batch []*procv1.Envelope // those of the frame frame returned last, until written
	size  int                // batch's frame's size encoded
}

type encodedEnv struct {
	size int
	typ  uint32 // its body_type_index
}

var errFrameChanged = errors.New("proc: a stream interceptor changed a link's frame, which is read-only")

// frame returns the frame of the leading envelopes of batch that fit in
// budget bytes, at least one and at most as many as the pools keep, and
// the message-body bytes they carry, and sizes it for Marshal. Its lists are
// its own, or never changed: gRPC may read it after Send returns.
func (e *frameEncoder) frame(batch []*outEnv, budget int) (*procv1.Frame, int) {
	k, size, body := e.fit(batch[:min(len(batch), poolEnvelopes)], budget)
	e.batch, e.size = make([]*procv1.Envelope, k), size
	for i, env := range batch[:k] {
		env.BodyTypeIndex = e.envs[i].typ
		e.batch[i] = &env.Envelope
	}
	return &procv1.Frame{Envelopes: e.batch, BodyTypes: slices.Clip(e.types)}, body
}

// written lets go of the envelopes of the frame frame returned last, which
// the link's queue has let go of too.
func (e *frameEncoder) written() { e.batch = nil }

// fit fills e's table for the leading envelopes of envs that fit in a frame
// of at most budget bytes, at least one, and returns how many, the frame's
// size encoded and the message-body bytes they carry.
func (e *frameEncoder) fit(envs []*outEnv, budget int) (k, size, body int) {
	if len(e.envs) > poolEnvelopes { // a burst's, not kept for the link's life
		e.envs, e.types, e.index = nil, nil, nil
	}
	e.types, e.envs = e.types[:0], e.envs[:0]
	clear(e.index)
	e.own = false
	last, lastIndex := "", uint32(0)
	for _, env := range envs {
		t := env.bodyType
		var typ uint32
		var table int // what t adds to the frame's types
		switch t {
		case "":
		case last:
			typ = lastIndex
		default:
			typ, table = e.typeOf(t)
		}
		s := e.envSize(&env.Envelope, typ)
		grow := 1 + protowire.SizeBytes(s) + table
		if k > 0 && size+grow > budget {
			break
		}
		if table > 0 {
			e.addType(t, typ)
		}
		last, lastIndex = t, typ
		e.envs = append(e.envs, encodedEnv{s, typ})
		k, size, body = k+1, size+grow, body+len(env.GetBody())
	}
	return k, size, body
}

// typeOf returns t's index in the frame's types, and what t adds to them
// if it is not there yet.
func (e *frameEncoder) typeOf(t string) (typ uint32, table int) {
	if i, ok := e.index[t]; ok {
		return i, 0
	}
	return uint32(len(e.types) + 1), bytesField(len(t))
}

// addType adds t, of index typ, to the frame's types: the last frame's as
// long as they are the same, and a copy from the first that is not.
func (e *frameEncoder) addType(t string, typ uint32) {
	switch i := len(e.types); {
	case e.own:
		e.types = append(e.types, t)
	case i < cap(e.types) && e.types[:i+1][i] == t:
		e.types = e.types[:i+1]
	default:
		e.types, e.own = append(slices.Clip(e.types), t), true
	}
	if e.index == nil {
		e.index = make(map[string]uint32)
	}
	e.index[t] = typ
}

func (e *frameEncoder) envSize(env *procv1.Envelope, typ uint32) int {
	n := varintField(uint64(env.GetKind())) +
		varintField(e.fromIncarnation(env)) + varintField(env.GetFromId()) +
		varintField(e.toIncarnation(env)) + varintField(env.GetToId()) +
		bytesField(len(env.GetToName())) + varintField(env.GetRef()) +
		varintField(uint64(env.GetStatus())) + bytesField(len(env.GetReason())) +
		varintField(uint64(typ)) + bytesField(len(env.GetBody())) +
		varintField(uint64(env.GetTimeoutNanos()))
	for k, v := range env.GetMetadata() {
		n += 1 + protowire.SizeBytes(mapEntrySize(k, v))
	}
	return n
}

// append appends f, which frame built, to b as frame sized it, and fails
// once an envelope is of another size or body type than frame gave it, or if
// the body types are of another size.
func (e *frameEncoder) append(b []byte, f *procv1.Frame) ([]byte, error) {
	start := len(b)
	for _, t := range f.GetBodyTypes() {
		b = appendString(b, 2, t)
	}
	for i, env := range f.GetEnvelopes() {
		enc := e.envs[i]
		b = protowire.AppendVarint(protowire.AppendTag(b, 1, protowire.BytesType), uint64(enc.size))
		n := len(b)
		if b = e.appendEnv(b, env); len(b)-n != enc.size || env.GetBodyTypeIndex() != enc.typ {
			return nil, errFrameChanged
		}
	}
	if len(b)-start != e.size {
		return nil, errFrameChanged
	}
	return b, nil
}

func (e *frameEncoder) appendEnv(b []byte, env *procv1.Envelope) []byte {
	b = appendVarint(b, 1, uint64(env.GetKind()))
	b = appendVarint(b, 2, e.fromIncarnation(env))
	b = appendVarint(b, 3, env.GetFromId())
	b = appendVarint(b, 4, e.toIncarnation(env))
	b = appendVarint(b, 5, env.GetToId())
	b = appendString(b, 6, env.GetToName())
	b = appendVarint(b, 7, env.GetRef())
	b = appendVarint(b, 8, uint64(env.GetStatus()))
	b = appendString(b, 9, env.GetReason())
	b = appendBytes(b, 11, env.GetBody())
	b = appendVarint(b, 13, uint64(env.GetTimeoutNanos()))
	b = appendVarint(b, 14, uint64(env.GetBodyTypeIndex()))
	for k, v := range env.GetMetadata() {
		b = protowire.AppendVarint(protowire.AppendTag(b, 15, protowire.BytesType), uint64(mapEntrySize(k, v)))
		b = protowire.AppendString(protowire.AppendTag(b, 1, protowire.BytesType), k)
		b = protowire.AppendString(protowire.AppendTag(b, 2, protowire.BytesType), v)
	}
	return b
}

func (e *frameEncoder) fromIncarnation(env *procv1.Envelope) uint64 { return wireFrom(env, e.self) }

func (e *frameEncoder) toIncarnation(env *procv1.Envelope) uint64 { return wireTo(env, e.to) }

// wireFrom and wireTo are env's incarnations as the wire has them, and back:
// XORed with those of the link's ends, the dialer's and the server's,
// unless env has none to send, as a reply names no sender and a target by
// name no incarnation.
func wireFrom(env *procv1.Envelope, dialer uint64) uint64 {
	if env.GetKind() == procv1.Kind_KIND_REPLY {
		return env.GetFromIncarnation()
	}
	return env.GetFromIncarnation() ^ dialer
}

func wireTo(env *procv1.Envelope, server uint64) uint64 {
	if env.GetToName() != "" {
		return env.GetToIncarnation()
	}
	return env.GetToIncarnation() ^ server
}

// varintField and bytesField are the sizes of a field of a number below 16
// holding v, or n bytes, which proto3 writes only when they are not 0.
func varintField(v uint64) int {
	if v == 0 {
		return 0
	}
	return 1 + protowire.SizeVarint(v)
}

func bytesField(n int) int {
	if n == 0 {
		return 0
	}
	return 1 + protowire.SizeBytes(n)
}

// mapEntrySize is the size of a metadata entry, which has both its fields,
// as protobuf writes it.
func mapEntrySize(k, v string) int {
	return 1 + protowire.SizeBytes(len(k)) + 1 + protowire.SizeBytes(len(v))
}

func appendVarint(b []byte, num protowire.Number, v uint64) []byte {
	if v == 0 {
		return b
	}
	return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
}

func appendString(b []byte, num protowire.Number, s string) []byte {
	if s == "" {
		return b
	}
	return protowire.AppendString(protowire.AppendTag(b, num, protowire.BytesType), s)
}

func appendBytes(b []byte, num protowire.Number, v []byte) []byte {
	if len(v) == 0 {
		return b
	}
	return protowire.AppendBytes(protowire.AppendTag(b, num, protowire.BytesType), v)
}

func encodeBody(env *outEnv, m proto.Message) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return fmt.Errorf("proc: encode: %w", err)
	}
	env.bodyType, env.Body = typeName(m), b
	return nil
}

// decodeBody is the message b encodes, of type t.
func decodeBody(b []byte, t bodyType) (proto.Message, error) {
	switch {
	case t.name == "":
		return nil, errors.New("proc: empty body")
	case t.mt == nil:
		return nil, fmt.Errorf("proc: this binary registers no message type %q", t.name)
	}
	m := t.mt.New().Interface()
	if err := proto.Unmarshal(b, m); err != nil {
		return nil, err
	}
	return m, nil
}

// bodyType is a body type's name, and its type if this binary registers it.
type bodyType struct {
	name string
	mt   protoreflect.MessageType
}

// bodyTypeOf looks name up in protobuf's registry, under its lock.
func bodyTypeOf(name string) bodyType {
	mt, _ := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(name)) // nil if it has none
	return bodyType{name, mt}
}

func typeName(m proto.Message) string {
	if m == nil {
		return ""
	}
	return string(m.ProtoReflect().Descriptor().FullName())
}
