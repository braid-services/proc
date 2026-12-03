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
		plain, cancel := (proc.Msg[proto.Message]{}).Context(ctx)
		defer cancel()
		if plain != ctx {
			t.Fatal("Msg.Context without metadata or deadline must return parent")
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
