package procserver_test

import (
	"context"
	"fmt"
	"net"

	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/procserver"
)

// Two nodes, each on a gRPC server of its own, and a call from one to a
// process on the other.
func ExampleStart() {
	ctx := context.Background()
	lis := map[string]net.Listener{}
	addrs := proc.StaticResolver{} // where each node's server listens
	for _, name := range []string{"web", "worker"} {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		lis[name], addrs[name] = l, l.Addr().String()
	}
	nodes := map[string]*proc.Node{}
	for _, name := range []string{"web", "worker"} {
		node, stop, err := procserver.Start(ctx, proc.Config{
			Name:        name,
			Resolver:    addrs,
			Admit:       proc.AdmitAll, // every node on this network is trusted
			DialOptions: procserver.Plaintext,
		}, lis[name])
		if err != nil {
			panic(err)
		}
		defer func() { _ = stop(ctx) }()
		nodes[name] = node
	}

	_, err := nodes["worker"].Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			_ = m.Reply(wrapperspb.String("hello, "+m.Body.GetValue()), nil)
		}
	}, proc.WithName("greeter"))
	if err != nil {
		panic(err)
	}
	greeter := proc.Named[*wrapperspb.StringValue]("worker", "greeter")
	reply, err := greeter.Call[*wrapperspb.StringValue](ctx, nodes["web"], wrapperspb.String("web"))
	fmt.Println(reply.GetValue(), err)
	// Output: hello, web <nil>
}
