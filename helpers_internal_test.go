package proc

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// newTestNode is node name of incarnation 1, with hooks if any, stopped when
// the test ends.
func newTestNode(t *testing.T, name string, hooks ...Hooks) *Node {
	t.Helper()
	n, err := NewNode(Config{Admit: AdmitAll, Name: name, Resolver: StaticResolver{}, Incarnation: 1, Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// hookLog is a Hooks that writes down the link events and dead letters it
// hears, in order.
type hookLog struct {
	mu    sync.Mutex
	lines []string
}

// hooks are its methods, as Hooks.
func (h *hookLog) hooks() Hooks {
	return Hooks{
		OnLinkUp: h.OnLinkUp, OnLinkDown: h.OnLinkDown, OnDeadLetter: h.OnDeadLetter,
	}
}

func (h *hookLog) add(line string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, line)
}

// log is what h heard so far.
func (h *hookLog) log() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.lines)
}

func (h *hookLog) OnLinkUp(peer NodeID)            { h.add("link-up " + peer.String()) }
func (h *hookLog) OnLinkDown(peer NodeID, _ error) { h.add("link-down " + peer.String()) }
func (h *hookLog) OnDeadLetter(from, to PID, body proto.Message, reason string) {
	h.add(fmt.Sprintf("dead-letter %v %v %s %s", from, to, typeName(body), reason))
}

// testConn is a client connection that is never dialed, for links built by
// hand.
func testConn(t *testing.T) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient("passthrough:///x", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	return cc
}

// testOutLink is an outbound link from n to peer built by hand, with no
// stream and no writer until the test gives it them.
func testOutLink(t *testing.T, n *Node, peer NodeID) *outLink {
	return &outLink{node: n, peer: peer, cc: testConn(t), enc: new(frameEncoder), q: newLinkQueue(),
		done: make(chan struct{}), cancel: func() {}}
}

// queuedLink registers a link from n to peer that nothing writes, so that
// what n sends to peer stays in its queue. It is taken away before n stops,
// which would wait for it to drain.
func queuedLink(t *testing.T, n *Node, peer NodeID) *outLink {
	l := testOutLink(t, n, peer)
	n.mu.Lock()
	n.setOut(n.record(peer.Name), peer.Name, l)
	n.mu.Unlock()
	t.Cleanup(func() {
		n.mu.Lock()
		n.setOut(n.record(peer.Name), peer.Name, nil)
		n.mu.Unlock()
		l.close(nil)
	})
	return l
}

// fakeStream is a server stream whose Send fails or whose Recv ends at will.
type fakeStream struct {
	grpc.ServerStream
	ctx     context.Context
	sendErr error
	recvErr error
	recv    chan *procv1.Frame
	ended   sync.Once
	// decode puts a frame RecvMsg received in its message; nil decodes it
	// as gRPC's codec does.
	decode func(*procv1.Frame, proto.Message) error
}

// end ends the stream: Recv returns recvErr from then on, as a real stream's
// does once its peer or its server has ended it. It may be called again.
func (f *fakeStream) end() { f.ended.Do(func() { close(f.recv) }) }

func (f *fakeStream) Context() context.Context { return f.ctx }

func (f *fakeStream) Send(*procv1.Hello) error {
	return f.sendErr
}

func (f *fakeStream) Recv() (*procv1.Frame, error) {
	if env, ok := <-f.recv; ok {
		return env, nil
	}
	return nil, f.recvErr
}

// RecvMsg puts what Recv returns in m, through decode.
func (f *fakeStream) RecvMsg(m any) error {
	fr, err := f.Recv()
	if err != nil {
		return err
	}
	if f.decode != nil {
		return f.decode(fr, m.(proto.Message))
	}
	return grpcDecode(fr, m.(proto.Message))
}

// grpcDecode unmarshals into m what the dialer of the link reading into m
// writes of fr, as gRPC's codec does.
func grpcDecode(fr *procv1.Frame, m proto.Message) error {
	return proto.Unmarshal(dialed(fr, m), m)
}

// dialed is fr as the dialer of the link reading into m writes it, with
// the incarnations serveLink gave m.
func dialed(fr *procv1.Frame, m proto.Message) []byte {
	in := m.(*frameIn)
	e := frameEncoder{self: in.from, to: in.self}
	types, _ := bodyTypes(fr)
	f, _ := built(&e, queueable(fr.GetEnvelopes(), types)...)
	b, _ := e.append(nil, f) // fails only for a frame changed since built
	return b
}

// built is envs as e builds them into one frame, which its codec then
// writes, and the frame's size encoded.
func built(e *frameEncoder, envs ...*outEnv) (*procv1.Frame, int) {
	f, _ := e.frame(envs, math.MaxInt)
	return f, e.size
}

// frameOf is a frame of envs.
func frameOf(envs ...*outEnv) *procv1.Frame {
	f, _ := built(&frameEncoder{}, envs...)
	return f
}

// bodyTypes names the type of each of fr's envelopes' bodies, "" for none;
// it is false if one is past those fr names.
func bodyTypes(fr *procv1.Frame) ([]string, bool) {
	var types []string
	for _, env := range fr.GetEnvelopes() {
		name := ""
		if i := int(env.GetBodyTypeIndex()); i > len(fr.GetBodyTypes()) {
			return nil, false
		} else if i != 0 {
			name = fr.GetBodyTypes()[i-1]
		}
		types = append(types, name)
	}
	return types, true
}

// queueable are copies of envs, with bodies of types, as a link's queue
// holds them.
func queueable(envs []*procv1.Envelope, types []string) []*outEnv {
	var out []*outEnv
	for i, env := range envs {
		o := &outEnv{bodyType: types[i]}
		proto.Merge(&o.Envelope, env)
		o.BodyTypeIndex = 0
		out = append(out, o)
	}
	return out
}

type fakeClientStream struct {
	grpc.ClientStream
	sendErr     error
	onSend      func()
	onCloseSend func()
	recv        chan error // if set, Recv returns what it receives; else it blocks
}

func (f *fakeClientStream) Send(*procv1.Frame) error {
	if f.onSend != nil {
		f.onSend()
	}
	return f.sendErr
}

func (f *fakeClientStream) Recv() (*procv1.Hello, error) { return nil, <-f.recv }

func (f *fakeClientStream) CloseSend() error {
	if f.onCloseSend != nil {
		f.onCloseSend()
	}
	return nil
}

// sized is an envelope that encodes to size bytes.
func sized(t *testing.T, size int) *outEnv {
	t.Helper()
	env := &outEnv{Envelope: procv1.Envelope{Kind: procv1.Kind_KIND_SEND}}
	for n := size - 8; n <= size; n++ {
		if env.Body = make([]byte, n); proto.Size(&env.Envelope) == size {
			return env
		}
	}
	t.Fatalf("no envelope of %d bytes", size)
	return nil
}
