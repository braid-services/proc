package procserver_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/internal/testpb"
	"braid.services/proc/procserver"
)

// echo answers each call with its request.
func echo(p *proc.Process[*testpb.Ping]) error {
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		_ = m.Reply(m.Body, nil)
	}
}

// two starts nodes a and b, each on a server of its own over TCP, with
// cfg's settings and each one's options, and stops them when the test ends.
func two(t *testing.T, cfg proc.Config, opts map[string][]procserver.Option) map[string]*proc.Node {
	t.Helper()
	lis := map[string]net.Listener{}
	addrs := proc.StaticResolver{}
	for _, name := range []string{"a", "b"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lis[name], addrs[name] = l, l.Addr().String()
	}
	nodes := map[string]*proc.Node{}
	for _, name := range []string{"a", "b"} {
		cfg := cfg
		cfg.Name, cfg.Resolver, cfg.Admit, cfg.DialOptions = name, addrs, proc.AdmitAll, procserver.Plaintext
		n, stop, err := procserver.Start(t.Context(), cfg, lis[name], opts[name]...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
		nodes[name] = n
	}
	return nodes
}

func TestTwoNodesCallEachOther(t *testing.T) {
	var streams atomic.Int64 // the links b's server took
	var registered *proc.Node
	nodes := two(t, proc.Config{}, map[string][]procserver.Option{"b": {
		procserver.WithServerOptions(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			streams.Add(1)
			return h(srv, ss)
		})),
		procserver.WithServices(func(n *proc.Node, s *grpc.Server) {
			if s == nil {
				t.Error("WithServices got no server")
			}
			registered = n
		}),
	}})
	if registered != nodes["b"] || nodes["b"].Info().StartedAt.IsZero() {
		t.Fatal("WithServices was not handed b, or b did not start")
	}
	if _, err := nodes["b"].Spawn(echo, proc.WithName("echo")); err != nil {
		t.Fatal(err)
	}
	r, err := proc.Named[*testpb.Ping]("b", "echo").Call[*testpb.Ping](t.Context(), nodes["a"], &testpb.Ping{N: 7})
	if err != nil || r.GetN() != 7 {
		t.Fatalf("a call from a to b: %v, %v", r, err)
	}
	if streams.Load() == 0 {
		t.Fatal("b's server options were not used")
	}
}

// A server takes the messages its node's Config.MaxMessageSize lets a peer
// send, past gRPC's 4 MiB.
func TestTheServerTakesMaxMessageSize(t *testing.T) {
	nodes := two(t, proc.Config{MaxMessageSize: 8 << 20}, nil)
	_, err := nodes["b"].Spawn(func(p *proc.Process[*wrapperspb.BytesValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(wrapperspb.Int64(int64(len(m.Body.GetValue()))), nil)
		}
	}, proc.WithName("size"))
	if err != nil {
		t.Fatal(err)
	}
	big := wrapperspb.Bytes(make([]byte, 6<<20))
	r, err := proc.Named[*wrapperspb.BytesValue]("b", "size").Call[*wrapperspb.Int64Value](t.Context(), nodes["a"], big)
	if err != nil || r.GetValue() != 6<<20 {
		t.Fatalf("a 6 MiB call: %v, %v", r, err)
	}
}

func TestStopStopsBothOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		lis := bufconn.Listen(1 << 16)
		n, stop, err := procserver.Start(t.Context(), proc.Config{Name: "a"}, lis)
		if err != nil {
			t.Fatal(err)
		}
		if err := stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := stop(context.Background()); err != nil {
			t.Fatalf("a second stop: %v", err)
		}
		if _, err := n.Spawn(echo); !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("the node runs on after stop: %v", err)
		}
		if _, err := lis.Dial(); err == nil {
			t.Fatal("the server serves on after stop")
		}
	})
}

// refusing is a Membership whose Watch fails.
type refusing struct{}

func (refusing) Watch(context.Context) (<-chan proc.MemberEvent, error) {
	return nil, errors.New("no membership")
}

func TestAFailedStartLeavesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name string
			cfg  proc.Config
			want string
		}{
			{"a config NewNode refuses", proc.Config{}, "Config.Name"},
			{"a Start that fails", proc.Config{Name: "a", Membership: refusing{}, Admit: proc.AdmitAll, Resolver: proc.StaticResolver{}}, "no membership"},
		} {
			lis := bufconn.Listen(1 << 16)
			n, stop, err := procserver.Start(t.Context(), tc.cfg, lis)
			if err == nil || !strings.Contains(err.Error(), tc.want) || n != nil || stop != nil {
				t.Fatalf("%s: %v, %v", tc.name, n, err)
			}
			if _, err := lis.Dial(); err == nil {
				t.Fatalf("%s: the listener is still open", tc.name)
			}
		}
	})
}

// failing is a listener whose Accept fails at once.
type failing struct{ net.Listener }

func (failing) Accept() (net.Conn, error) { return nil, errors.New("accept failed") }

func TestAServeThatFailsIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logged bytes.Buffer
		_, stop, err := procserver.Start(t.Context(), proc.Config{
			Name: "a", Logger: slog.New(slog.NewTextHandler(&logged, nil)),
		}, failing{bufconn.Listen(1 << 16)})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // Serve has failed
		if !strings.Contains(logged.String(), "accept failed") {
			t.Fatalf("logged %q", logged.String())
		}
		if err := stop(context.Background()); err == nil || !strings.Contains(err.Error(), "accept failed") {
			t.Fatalf("stop: %v", err)
		}
	})
}
