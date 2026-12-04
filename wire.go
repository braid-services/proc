package proc

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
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

// wire starts an envelope from a process of this node to one of the node it
// is sent to; the node names are the link's, not the envelope's.
func wire(kind procv1.Kind, from, to PID, name string) *procv1.Envelope {
	return &procv1.Envelope{
		Kind:            kind,
		FromIncarnation: from.Incarnation, FromId: from.ID,
		ToIncarnation: to.Incarnation, ToId: to.ID, ToName: wireName(name),
	}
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
// checks that the peer can be sent it (see fits).
func (n *Node) encode(env *procv1.Envelope, m proto.Message) error {
	if err := encodeBody(env, m); err != nil {
		return err
	}
	for k, v := range env.GetMetadata() {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return fmt.Errorf("proc: encode: metadata %q is not valid UTF-8", k)
		}
	}
	return n.fits(env)
}

// fits fails an envelope larger than a peer's server takes, which would end
// the link it went on.
func (n *Node) fits(env *procv1.Envelope) error {
	if size, limit := proto.Size(env), n.cfg.MaxMessageSize-frameOverhead; size > limit {
		return fmt.Errorf("%w: %d bytes encoded, Config.MaxMessageSize allows %d", ErrTooLarge, size, limit)
	}
	return nil
}

// frameCodec is the dialer's codec of a link's stream. A Frame it marshals
// as gRPC's proto codec does, but from the sizes frameOf has just cached in
// its envelopes, rather than sizing each again: the link's writer sizes and
// sends them, and nothing changes a queued envelope. Anything else, such as
// what the stream reads, the Hello, goes through gRPC's codec.
type frameCodec struct{}

func (frameCodec) Name() string { return grpcproto.Name }

func (frameCodec) Unmarshal(data mem.BufferSlice, v any) error {
	return encoding.GetCodecV2(grpcproto.Name).Unmarshal(data, v)
}

func (frameCodec) Marshal(v any) (mem.BufferSlice, error) {
	f, ok := v.(*procv1.Frame)
	if !ok { // a stream interceptor's own message
		return encoding.GetCodecV2(grpcproto.Name).Marshal(v)
	}
	opts := proto.MarshalOptions{UseCachedSize: true}
	size := opts.Size(f)
	if mem.IsBelowBufferPoolingThreshold(size) {
		b, err := opts.Marshal(f)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}
	pool := mem.DefaultBufferPool()
	buf := pool.Get(size)
	if _, err := opts.MarshalAppend((*buf)[:0], f); err != nil {
		return nil, err // buf goes to the collector, not back to the pool
	}
	return mem.BufferSlice{mem.NewBuffer(buf, pool)}, nil
}

func encodeBody(env *procv1.Envelope, m proto.Message) error {
	b, err := proto.Marshal(m)
	if err != nil {
		return fmt.Errorf("proc: encode: %w", err)
	}
	env.BodyType, env.Body = typeName(m), b
	return nil
}

func decodeBody(env *procv1.Envelope) (proto.Message, error) {
	if env.GetBodyType() == "" {
		return nil, errors.New("proc: empty body")
	}
	mt, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(env.GetBodyType()))
	if err != nil {
		return nil, err
	}
	m := mt.New().Interface()
	if err := proto.Unmarshal(env.GetBody(), m); err != nil {
		return nil, err
	}
	return m, nil
}

func typeName(m proto.Message) string {
	if m == nil {
		return ""
	}
	return string(m.ProtoReflect().Descriptor().FullName())
}
