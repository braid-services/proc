package proc_test

import (
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/proctest"
)

func TestMetadataMerge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := proc.WithMetadata(t.Context(), proc.Metadata{"a": "1", "b": "1"})
		ctx = proc.WithMetadata(ctx, proc.Metadata{"b": "2"})
		md := proc.MetadataFrom(ctx)
		if md["a"] != "1" || md["b"] != "2" || proc.MetadataFrom(t.Context()) != nil {
			t.Fatalf("%v", md)
		}
		m := proc.Msg[proto.Message]{Metadata: md}
		withMD, cancel := m.Context(t.Context())
		defer cancel()
		if proc.MetadataFrom(withMD)["b"] != "2" {
			t.Fatal("Msg.Context")
		}
		if _, ok := withMD.Deadline(); ok {
			t.Fatal("a message that is not a call has no deadline")
		}
		merged, cancel := (proc.Msg[proto.Message]{Metadata: proc.Metadata{"c": "3"}}).Context(ctx)
		defer cancel()
		if md := proc.MetadataFrom(merged); md["a"] != "1" || md["b"] != "2" || md["c"] != "3" {
			t.Fatalf("a message's metadata over its parent's: %v", md)
		}
		plain, cancel := (proc.Msg[proto.Message]{}).Context(ctx)
		defer cancel()
		if !maps.Equal(proc.MetadataFrom(plain), md) || plain.Done() != ctx.Done() {
			t.Fatal("Msg.Context without metadata or deadline must carry parent's, and end with it")
		}
	})
}

func TestMetadataPropagates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		col, ch := collector(t, b)
		if err := col.Send(proc.WithMetadata(t.Context(), proc.Metadata{"trace": "abc"}), a, &testpb.Ping{}); err != nil {
			t.Fatal(err)
		}
		if m := recv(t, ch); m.Metadata["trace"] != "abc" {
			t.Fatalf("metadata %v", m.Metadata)
		}
	})
}

func TestInheritanceEndsWithHandling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		sink, got := collector(t, a)
		// After a ReceiveTimeout, nothing is being handled: sends inherit nothing.
		p, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			_ = sink.Send(p.Context(), p, &testpb.Ping{N: 1}) // inherits
			if _, err := p.ReceiveTimeout(time.Millisecond); err == nil {
				t.Error("expected timeout")
			}
			return sink.Send(p.Context(), p, &testpb.Ping{N: 2}) // inherits nothing
		})
		_ = p.Send(proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"}), a, &testpb.Ping{})
		if m := recv(t, got); m.Metadata["tenant"] != "acme" {
			t.Fatalf("1: %v", m.Metadata)
		}
		if m := recv(t, got); len(m.Metadata) != 0 {
			t.Fatalf("2: %v", m.Metadata)
		}
	})
}

func TestCallMergesContextMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		probe, got := answering(t, a)
		// A call from a process carries what it inherited and what ctx adds.
		p, _ := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
			if _, err := p.Receive(); err != nil {
				return err
			}
			ctx := proc.WithMetadata(t.Context(), proc.Metadata{"extra": "1"})
			_, err := probe.Call[*testpb.Pong](ctx, p, &testpb.Ping{})
			return err
		})
		_ = p.Send(proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"}), a, &testpb.Ping{})
		if md := recv(t, got).Metadata; md["tenant"] != "acme" || md["extra"] != "1" {
			t.Fatalf("got %v", md)
		}
	})
}

// WithMetadata merges over what ctx carries, a single entry included.
func TestWithMetadataMergesOverOneEntry(t *testing.T) {
	ctx := proc.WithMetadata(t.Context(), proc.Metadata{"a": "1"})
	ctx = proc.WithMetadata(ctx, proc.Metadata{"b": "2"})
	if md := proc.MetadataFrom(ctx); !maps.Equal(md, proc.Metadata{"a": "1", "b": "2"}) {
		t.Fatal(md)
	}
}

// A send or call with WithOnlyMetadata carries its metadata alone: nothing
// the process inherited or ctx held, and what a WithMetadata over it adds.
func TestWithOnlyMetadataInheritsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		for _, at := range []string{"a", "b"} {
			sink, got := collector(t, c.Node(at))
			probe, asked := answering(t, c.Node(at))
			called := make(chan struct{})
			p, err := a.Spawn[*testpb.Ping](func(p *proc.Process[*testpb.Ping]) error {
				defer close(called)
				if _, err := p.Receive(); err != nil {
					return err
				}
				only := proc.WithOnlyMetadata(proc.WithMetadata(t.Context(), proc.Metadata{"ctx": "1"}), proc.Metadata{"own": "1"})
				if err := sink.Send(only, p, &testpb.Ping{}); err != nil {
					t.Error(err)
				}
				if _, err := probe.Call[*testpb.Pong](proc.WithMetadata(only, proc.Metadata{"more": "1"}), p, &testpb.Ping{}); err != nil {
					t.Error(err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := p.Send(proc.WithMetadata(t.Context(), proc.Metadata{"tenant": "acme"}), a, &testpb.Ping{}); err != nil {
				t.Fatal(err)
			}
			if md := recv(t, got).Metadata; !maps.Equal(md, proc.Metadata{"own": "1"}) {
				t.Fatalf("send to %s: %v", at, md)
			}
			if md := recv(t, asked).Metadata; !maps.Equal(md, proc.Metadata{"own": "1", "more": "1"}) {
				t.Fatalf("call to %s: %v", at, md)
			}
			within(t, called, "the call's return")
		}
	})
}
