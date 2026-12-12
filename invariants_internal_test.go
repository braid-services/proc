package proc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"

	"braid.services/proc/internal/testpb"
	procv1 "braid.services/proc/proto/braid/proc/v1"
)

// Tests of docs/INVARIANTS.md's invariants that reach what the API cannot set up:
// a link's writer, the settling count, an inbound link being announced, the
// wire's version.

// recordingClientStream is a link's client stream that hands what is
// written on it to frames.
type recordingClientStream struct {
	grpc.ClientStream
	frames chan<- *procv1.Frame
}

func (s recordingClientStream) Send(f *procv1.Frame) error { s.frames <- f; return nil }

func (recordingClientStream) Recv() (*procv1.Hello, error) { select {} }

func (recordingClientStream) CloseSend() error { return nil }

// What a process sends a peer and the Down of its exit go out on one link,
// in the order they were made: its last message arrives before its Down,
// even when the writer takes them in one batch.
// Guards I02.
func TestALastMessageGoesOutBeforeItsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestNode(t, "b")
		l := queuedLink(t, b, NodeID{Name: "a", Incarnation: 1})
		watcher := PID{Node: "a", Incarnation: 1, ID: 9}
		start := make(chan struct{})
		p, err := b.Spawn(func(p *Process[*testpb.Ping]) error {
			<-start
			for i := range 3 {
				if err := p.SendTo(watcher, &testpb.Ping{N: int64(i + 1)}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		b.dispatch(nil, "a", nil, &procv1.Envelope{Kind: procv1.Kind_KIND_MONITOR,
			FromIncarnation: 1, FromId: watcher.ID, ToIncarnation: 1, ToId: p.PID().ID, Ref: 7}, bodyType{}, nil)
		close(start)
		synctest.Wait() // it has exited, and all it sent waits on the link, unwritten

		frames := make(chan *procv1.Frame, 4)
		l.stream = recordingClientStream{frames: frames}
		go l.writeLoop()
		synctest.Wait()
		close(frames)
		var kinds []procv1.Kind
		for f := range frames {
			for _, env := range f.GetEnvelopes() {
				kinds = append(kinds, env.GetKind())
			}
		}
		if want := []procv1.Kind{procv1.Kind_KIND_SEND, procv1.Kind_KIND_SEND, procv1.Kind_KIND_SEND, procv1.Kind_KIND_DOWN}; !slices.Equal(kinds, want) {
			t.Fatalf("written %v, want %v", kinds, want)
		}
	})
}

// Each settle undoes one change to a peer's links: with two under way, a new
// link waits until both are carried out, and the count is gone then.
// Guards I05.
func TestEachSettleUndoesOneChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newTestNode(t, "a")
		n.mu.Lock()
		n.record("b").settling += 2
		n.mu.Unlock()
		settled := make(chan struct{})
		go func() { // as admitIn and admitOut wait
			n.mu.Lock()
			for n.known("b").settling > 0 {
				n.settled.Wait()
			}
			n.mu.Unlock()
			close(settled)
		}()
		n.settle("b")
		synctest.Wait()
		select {
		case <-settled:
			t.Fatal("settled with a change still under way")
		default:
		}
		n.settle("b")
		<-settled
		n.mu.Lock()
		defer n.mu.Unlock()
		if left := n.known("b").settling; left != 0 {
			t.Fatalf("settling keeps %d for b", left)
		}
	})
}

// lockProbe is a Resolver's error whose Error, once armed, notes whether
// the node's lock was held while it ran.
type lockProbe struct {
	n            *Node
	armed, under atomic.Bool
}

func (e *lockProbe) Error() string {
	if !e.armed.Load() {
		return "no address"
	}
	if e.n.mu.TryLock() {
		e.n.mu.Unlock()
	} else {
		e.under.Store(true)
	}
	return "no address"
}

// A send while dials back off fails with the failed dial's error, which it
// wraps, made with no lock held: its text is the Resolver's code, which may
// read the node.
// Guards I23.
func TestABackedOffSendFormatsNoErrorUnderALock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cause := &lockProbe{}
		n, err := NewNode(Config{Admit: AdmitAll, Name: "a", Incarnation: 1,
			Resolver: ResolverFunc(func(context.Context, string) (string, error) { return "", cause })})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.Stop(context.Background()) })
		cause.n = n
		for i := range 2 { // the first dials and fails; the second fails at once
			// Armed only once the node is quiet: during the first, the
			// sender may still hold n.mu as the dial formats the error.
			cause.armed.Store(i == 1)
			if err := AddrOf[*testpb.Ping](PID{Node: "b", Incarnation: 1, ID: 1}).Send(t.Context(), n, &testpb.Ping{}); !errors.Is(err, cause) {
				t.Fatalf("got %v", err)
			}
			synctest.Wait()
		}
		n.mu.Lock()
		backoff := n.known("b").backoff != nil
		n.mu.Unlock()
		if !backoff {
			t.Fatal("dials to b do not back off")
		}
		if cause.under.Load() {
			t.Fatal("the Resolver's error was formatted under the node's lock")
		}
	})
}

// Stop waits for an inbound link's start to be announced, as it does for a
// dial's: no hook runs after Stop has returned.
// Guards I11.
func TestStopWaitsForAnInboundLinkAnnouncing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &gatedHooks{gate: make(chan struct{})}
		a, b := bufconnPair(t, h.hooks(), nil)
		sink, err := a.Spawn(func(p *Process[*testpb.Ping]) error {
			for {
				if _, err := p.Receive(); err != nil {
					return err
				}
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := sink.Send(t.Context(), b, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // a's OnLinkUp for the link from b waits on the gate
		stopped := make(chan struct{})
		go func() { _ = a.Stop(context.Background()); close(stopped) }()
		synctest.Wait()
		returned := false
		select {
		case <-stopped:
			returned = true
		default:
		}
		close(h.gate)
		<-stopped
		if returned {
			t.Fatal("Stop returned while an inbound link ran OnLinkUp")
		}
	})
}

// wireHashes are, for each protocol version, the hashes (wireHash) of the
// wires it was spoken on. A change to proc.proto that leaves what peers
// send each other as it was, a comment or a rename, adds its hash under the
// same version. Version 1 is the wire of v0.1.0, version 2 that of v0.4.0,
// version 3 that of the release after v0.4.3.
var wireHashes = map[int][]string{
	1: {"4a7a489a89d423a2"},
	2: {"a0a0203626e13444"},
	3: {"6f360b546228e794"},
}

// wireHash hashes what peers must agree on: the node protocol's descriptor
// and the handshake's metadata keys, the md constants of link.go.
func wireHash(t *testing.T) string {
	t.Helper()
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(protodesc.ToFileDescriptorProto(procv1.File_braid_proc_v1_proc_proto))
	if err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	h.Write(b)
	for _, key := range metadataKeys(t) {
		h.Write([]byte(key + "\n"))
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// metadataKeys are the values of link.go's constants named md…, sorted.
func metadataKeys(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "link.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, spec := range g.Specs {
			v := spec.(*ast.ValueSpec)
			for i, name := range v.Names {
				if !strings.HasPrefix(name.Name, "md") || i >= len(v.Values) {
					continue
				}
				lit, ok := v.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Fatalf("%s is not a string literal", name.Name)
				}
				key, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				keys = append(keys, key)
			}
		}
	}
	if len(keys) == 0 {
		t.Fatal("no md constants in link.go")
	}
	slices.Sort(keys)
	return keys
}

// The wire changes only with protoVersion: a change to proc.proto, or a
// metadata key added to the handshake or changed, fails here until the
// version is bumped and the new wire's hash recorded.
// Guards I27.
func TestTheWireChangesWithItsVersion(t *testing.T) {
	if got := wireHash(t); !slices.Contains(wireHashes[protoVersion], got) {
		t.Fatalf("the wire hashes to %s, which protocol %d was never spoken on: bump protoVersion (link.go) and record the hash in wireHashes, or add it under %d if the bytes peers send are as they were", got, protoVersion, protoVersion)
	}
}
