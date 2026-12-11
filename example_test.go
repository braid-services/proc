package proc_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
)

// startNodes starts a node for each name, each behind a gRPC server of its
// own, as a program starts one per host; in-memory connections stand in for
// the network. stop stops them all.
func startNodes(names ...string) (nodes []*proc.Node, stop func()) {
	listeners, addrs := map[string]*bufconn.Listener{}, proc.StaticResolver{}
	for _, name := range names {
		listeners[name], addrs[name] = bufconn.Listen(1<<20), "passthrough:///"+name
	}
	dial := grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		return listeners[name].DialContext(ctx)
	})
	var servers []*grpc.Server
	var serving sync.WaitGroup
	for _, name := range names {
		node, err := proc.NewNode(proc.Config{
			Name:     name,
			Resolver: addrs,
			Admit:    proc.AdmitAll,
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), dial}
			},
			Logger: slog.New(slog.DiscardHandler),
		})
		if err != nil {
			panic(err)
		}
		srv := grpc.NewServer()
		node.Register(srv)
		serving.Go(func() { _ = srv.Serve(listeners[name]) })
		if err := node.Start(context.Background()); err != nil {
			panic(err)
		}
		nodes, servers = append(nodes, node), append(servers, srv)
	}
	return nodes, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for i, node := range nodes {
			if err := node.Stop(ctx); err != nil {
				panic(err)
			}
			servers[i].Stop()
		}
		serving.Wait()
	}
}

func ExampleNewNode() {
	node, err := proc.NewNode(proc.Config{
		Name: "orders",
		// Where the other nodes' gRPC servers listen.
		Resolver: proc.StaticResolver{"stock": "stock.internal:7070"},
		// Every peer that reaches the server is let in; across a network
		// that is not trusted, Admit checks each peer's credentials, as
		// Config's mutual-TLS example does.
		Admit: proc.AdmitAll,
		// The options for the connections to each peer: credentials,
		// keepalive, interceptors.
		DialOptions: func(string) []grpc.DialOption {
			return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		},
	})
	if err != nil {
		fmt.Println(err)
		return
	}

	// Peers reach the node through a gRPC server the program owns.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Println(err)
		return
	}
	// Its flow-control windows are fixed, as Register asks.
	srv := grpc.NewServer(grpc.InitialWindowSize(1<<20), grpc.InitialConnWindowSize(1<<20))
	node.Register(srv)
	var serving sync.WaitGroup
	serving.Go(func() { _ = srv.Serve(lis) })
	defer serving.Wait()
	defer srv.Stop()

	ctx := context.Background()
	fmt.Println(node.Start(ctx), node.ID().Name, len(node.Info().Links))
	fmt.Println(node.Stop(ctx))

	// A Config that cannot work fails at once.
	_, err = proc.NewNode(proc.Config{Name: "stock", DialTimeout: -time.Second})
	fmt.Println(err)
	// Output:
	// <nil> orders 0
	// <nil>
	// proc: Config.DialTimeout is -1s, negative
}

func ExampleNode_Spawn() {
	nodes, stop := startNodes("a")
	defer stop()
	node, ctx := nodes[0], context.Background()

	// A counter adds up what it is sent, and answers a call with the total.
	counter, err := node.Spawn(func(p *proc.Process[*wrapperspb.Int64Value]) error {
		var total int64
		for {
			m, err := p.Receive()
			if err != nil {
				return err // its node stops, or it is asked to exit
			}
			total += m.Body.GetValue()
			if m.IsCall() {
				_ = m.Reply(wrapperspb.Int64(total), nil)
			}
		}
	}, proc.WithName("counter"))
	if err != nil {
		fmt.Println(err)
		return
	}
	_ = counter.Send(ctx, node, wrapperspb.Int64(2))
	total, err := counter.Call[*wrapperspb.Int64Value](ctx, node, wrapperspb.Int64(3))
	fmt.Println(total.GetValue(), err)

	// The name is the counter's until it exits.
	_, err = node.Spawn(func(*proc.Process[*wrapperspb.Int64Value]) error { return nil }, proc.WithName("counter"))
	fmt.Println(err)
	// Output:
	// 5 <nil>
	// proc: name already registered
}

func ExampleAddr_Send() {
	nodes, stop := startNodes("a")
	defer stop()
	node, ctx := nodes[0], context.Background()

	// A journal keeps the words it is sent, and answers a call with them.
	journal, _ := node.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		var words []string
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if m.IsCall() {
				_ = m.Reply(wrapperspb.String(strings.Join(words, " ")), nil)
			} else {
				words = append(words, m.Body.GetValue())
			}
		}
	})
	for _, w := range []string{"one", "two", "three"} {
		if err := journal.Send(ctx, node, wrapperspb.String(w)); err != nil {
			fmt.Println(err)
		}
	}
	// Messages from one sender arrive in the order sent: the call comes
	// after the three words.
	words, _ := journal.Call[*wrapperspb.StringValue](ctx, node, &wrapperspb.StringValue{})
	fmt.Println(words.GetValue())

	// A message to a process that is not there is a dead letter, not an
	// error: Send says only whether the message could be sent.
	nobody := proc.Named[*wrapperspb.StringValue]("a", "nobody")
	fmt.Println(nobody.Send(ctx, node, wrapperspb.String("hello")))
	// Output:
	// one two three
	// <nil>
}

func ExampleAddr_Call() {
	nodes, stop := startNodes("a")
	defer stop()
	node := nodes[0]

	errNegative := errors.New("negative")
	sqrt, _ := node.Spawn(func(p *proc.Process[*wrapperspb.DoubleValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if x := m.Body.GetValue(); x < 0 {
				_ = m.Reply(nil, errNegative)
			} else {
				_ = m.Reply(wrapperspb.Double(math.Sqrt(x)), nil)
			}
		}
	})
	// A call waits for its answer for as long as ctx lets it.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	root, err := sqrt.Call[*wrapperspb.DoubleValue](ctx, node, wrapperspb.Double(2))
	fmt.Printf("%.4f %v\n", root.GetValue(), err)

	// The handler's error comes back as a *RemoteError, which errors.Is
	// matches by its text.
	_, err = sqrt.Call[*wrapperspb.DoubleValue](ctx, node, wrapperspb.Double(-1))
	fmt.Println(err, errors.Is(err, errNegative))

	// A process that does not exist is ErrNoProc.
	nobody := proc.Named[*wrapperspb.DoubleValue]("a", "nobody")
	_, err = nobody.Call[*wrapperspb.DoubleValue](ctx, node, wrapperspb.Double(4))
	fmt.Println(errors.Is(err, proc.ErrNoProc))
	// Output:
	// 1.4142 <nil>
	// negative true
	// true
}

// worker ends, with the reason it is sent, once it is sent one.
func worker(p *proc.Process[*wrapperspb.StringValue]) error {
	m, err := p.Receive()
	if err != nil {
		return err
	}
	return errors.New(m.Body.GetValue())
}

func ExampleProcess_Monitor() {
	nodes, stop := startNodes("a")
	defer stop()
	node, ctx := nodes[0], context.Background()
	w, _ := node.Spawn(worker)

	// A process monitors the worker and a name no process holds, tells the
	// worker to end, and reports each Down as it comes.
	reports := make(chan string, 2)
	_, _ = node.Spawn(func(p *proc.Process[proto.Message]) error {
		watched := map[proc.Ref]string{}
		watched[p.Monitor(w)] = "worker"
		watched[p.Monitor(proc.Name{Node: "a", Name: "nobody"})] = "nobody"
		_ = w.Send(ctx, p, wrapperspb.String("out of work"))
		for range 2 {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			reports <- watched[m.Down.Ref] + ": " + m.Down.Reason
		}
		return nil
	})
	fmt.Println(<-reports)
	fmt.Println(<-reports)
	// Output:
	// nobody: noproc
	// worker: out of work
}

func ExampleProcess_Link() {
	nodes, stop := startNodes("a")
	defer stop()
	node, ctx := nodes[0], context.Background()

	// A process linked to a worker ends with it, with its reason...
	errs := make(chan error, 1)
	w1, _ := node.Spawn(worker)
	_, _ = node.Spawn(func(p *proc.Process[proto.Message]) error {
		p.Link(w1)
		_ = w1.Send(ctx, p, wrapperspb.String("crashed"))
		_, err := p.Receive() // the worker's exit asks this process to exit
		errs <- err
		return err
	})
	fmt.Println(<-errs)

	// ...unless it traps exits: then the exit comes as a message.
	exits := make(chan *proc.Exited, 1)
	w2, _ := node.Spawn(worker)
	_, _ = node.Spawn(func(p *proc.Process[proto.Message]) error {
		p.SetTrapExit(true)
		p.Link(w2)
		_ = w2.Send(ctx, p, wrapperspb.String("crashed"))
		m, err := p.Receive()
		if err != nil {
			return err
		}
		exits <- m.Exited
		return nil
	})
	fmt.Println((<-exits).Reason)
	// Output:
	// proc: exit: crashed
	// crashed
}

func Example_twoNodes() {
	nodes, stop := startNodes("a", "b")
	defer stop()
	a, b := nodes[0], nodes[1]

	// A process on b, under a name.
	_, err := b.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			greeting := "hello " + m.Body.GetValue() + ", from " + p.Node().ID().Name
			_ = m.Reply(wrapperspb.String(greeting), nil)
		}
	}, proc.WithName("greeter"))
	if err != nil {
		fmt.Println(err)
		return
	}

	// From a, its address is the same as from b: the first call dials b,
	// and b's reply dials a.
	greeter := proc.Named[*wrapperspb.StringValue]("b", "greeter")
	greeting, err := greeter.Call[*wrapperspb.StringValue](context.Background(), a, wrapperspb.String("a"))
	fmt.Println(greeting.GetValue(), err)
	for _, l := range a.Info().Links {
		fmt.Println(l.Peer.Name, l.Outbound, l.State)
	}
	// Output:
	// hello a, from b <nil>
	// b true up
	// b false up
}

func Example_nodeDown() {
	nodes, stop := startNodes("a", "b")
	defer stop()
	a, b := nodes[0], nodes[1]

	// A process on b that runs until it is asked to exit.
	sleeper, _ := b.Spawn(func(p *proc.Process[proto.Message]) error {
		<-p.Context().Done()
		return context.Cause(p.Context())
	})

	// A process on a monitors it, says so, and passes on the Down.
	monitoring := make(chan struct{})
	downs := make(chan *proc.Down, 1)
	_, _ = a.Spawn(func(p *proc.Process[proto.Message]) error {
		p.Monitor(sleeper) // the first message to b: it dials b
		close(monitoring)
		m, err := p.Receive()
		if err != nil {
			return err
		}
		downs <- m.Down
		return nil
	})
	<-monitoring

	// The network between a and b fails, as Disconnect makes it: a declares
	// b down, and the monitor fires, although the sleeper still runs.
	a.Disconnect("b")
	d := <-downs
	fmt.Println(d.PID == sleeper.PID(), d.Reason)
	// Output: true noconnection
}
