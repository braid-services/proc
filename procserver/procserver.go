// Package procserver runs a proc node on a gRPC server of its own: the
// server, the goroutine that serves it, and the order the two stop in,
// which a program that serves a node otherwise writes itself.
//
//	lis, err := net.Listen("tcp", ":7001")
//	…
//	node, stop, err := procserver.Start(ctx, proc.Config{
//		Name:        "worker",
//		Resolver:    proc.StaticResolver{"web": "web.internal:7001"},
//		Admit:       proc.AdmitAll,
//		DialOptions: procserver.Plaintext,
//	}, lis)
//	…
//	defer stop(context.Background())
//
// It takes the listener the program opened, so proc opens none, and the
// program's gRPC services and server options go on the same server
// (WithServices, WithServerOptions). A program that runs several services
// of its own, or that already has a server, registers the node on it with
// Node.Register instead.
package procserver

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"net"
	"runtime/pprof"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"braid.services/proc"
)

// Option configures Start.
type Option func(*options)

type options struct {
	server   []grpc.ServerOption
	services []func(*proc.Node, *grpc.Server)
}

// WithServerOptions gives the server these options: its credentials,
// keepalive and message size, say. They come after Start's own, which
// they override: a message size as Config.MaxMessageSize asks, and
// flow-control windows fixed at 1 MiB. A link carries at most its window a
// round trip, 10 MiB/s to a peer 100 ms away: a program whose peers are
// that far gives larger windows (grpc.InitialWindowSize and
// grpc.InitialConnWindowSize).
func WithServerOptions(opts ...grpc.ServerOption) Option {
	return func(o *options) { o.server = append(o.server, opts...) }
}

// WithServices registers the program's own gRPC services on the node's
// server, before it serves.
func WithServices(fn func(n *proc.Node, s *grpc.Server)) Option {
	return func(o *options) { o.services = append(o.services, fn) }
}

// Plaintext is Config.DialOptions for links without TLS, which gRPC refuses
// to dial unless told: for one machine, or a network whose every host is
// trusted.
func Plaintext(string) []grpc.DialOption {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

// Start makes a node of cfg, mounts it on a new gRPC server with what
// WithServices registers, serves lis, and starts the node, ctx bounding
// Node.Start. Start takes lis over: the server closes it as it stops, and
// Start closes it at once when it fails, leaving nothing running.
//
// stop stops the node, ctx bounding Node.Stop, then the server, and returns
// once the server's Serve has returned, with what either failed with. A
// call after the first returns what the first did. Stop the node with stop,
// not Node.Stop, which leaves the server serving. A Serve that fails while
// the node runs logs its error on cfg.Logger, slog.Default() if unset.
func Start(ctx context.Context, cfg proc.Config, lis net.Listener, opts ...Option) (node *proc.Node, stop func(context.Context) error, err error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	node, err = proc.NewNode(cfg)
	if err != nil {
		return nil, nil, errors.Join(err, lis.Close())
	}
	// The server takes what the node's peers send it, as Config.MaxMessageSize
	// asks, under fixed flow-control windows (Node.Register says why); an
	// option of the program's, after them, overrides them.
	srv := grpc.NewServer(append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(max(cfg.MaxMessageSize, 4<<20)),
		grpc.InitialWindowSize(1 << 20), grpc.InitialConnWindowSize(1 << 20),
	}, o.server...)...)
	node.Register(srv)
	for _, fn := range o.services {
		fn(node, srv)
	}
	log := cmp.Or(cfg.Logger, slog.Default())
	served := make(chan error, 1)
	go func() {
		pprof.SetGoroutineLabels(context.Background()) // the server's goroutines are no process's
		// ErrServerStopped is a stop that came before Serve did.
		if err := srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			log.Error("procserver: the node's gRPC server failed", "node", cfg.Name, "err", err)
			served <- err
			return
		}
		served <- nil
	}()
	var (
		once    sync.Once
		stopped error
	)
	stop = func(ctx context.Context) error {
		once.Do(func() {
			err := node.Stop(ctx)
			srv.Stop()
			stopped = errors.Join(err, <-served)
		})
		return stopped
	}
	if err := node.Start(ctx); err != nil {
		return nil, nil, errors.Join(err, stop(context.WithoutCancel(ctx)))
	}
	return node, stop, nil
}
