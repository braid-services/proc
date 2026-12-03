<p align="center"><img src="docs/braid.svg" alt="" width="100%"></p>

# proc

[![CI](https://github.com/braid-services/proc/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/proc/actions/workflows/ci.yml)

Erlang-style processes for Go over gRPC: goroutines with typed mailboxes,
addressed by a PID or a name. `Send`, `Call`, `Monitor`, `Link` and `Exit`
work the same whether the target runs in this binary or on another node. A
node is one gRPC service on a `*grpc.Server` the application owns; proc
opens no listener and reads no environment.

```sh
go get braid.services/proc
```

Go 1.27.1 or later: `Addr.Call` is a generic method.

**Pre-1.0.** v0.1.0, the first release, is not tagged yet. Until 1.0 a
minor release may change the API and the wire; [CHANGES.md](CHANGES.md)
says what changed and how to move.

## Example

```go
package main

import (
	"context"
	"fmt"

	"braid.services/proc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func main() {
	ctx := context.Background()
	node, err := proc.NewNode(proc.Config{
		Name:     "a",
		Resolver: proc.StaticResolver{"b": "10.0.0.2:9000"}, // where peers' gRPC servers listen
		Admit:    proc.AdmitAll,                             // trusts the network; see AdmitTLS
	})
	if err != nil {
		panic(err)
	}
	defer node.Stop(ctx)
	// A process whose mailbox takes *wrapperspb.StringValue, and nothing else.
	greeter, _ := node.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err // asked to exit, or the node is stopping
			}
			fmt.Println("got", m.Body.GetValue())
			if m.IsCall() {
				m.Reply(wrapperspb.String("hello, "+m.Body.GetValue()), nil)
			}
		}
	}, proc.WithName("greeter"))

	greeter.Send(ctx, node, wrapperspb.String("a message")) // returns once queued
	r, err := greeter.Call[*wrapperspb.StringValue](ctx, node, wrapperspb.String("world"))
	fmt.Println(r.GetValue(), err)
}
```

It prints:

```
got a message
got world
hello, world <nil>
```

The address `Spawn` returns carries the mailbox's type, so sending anything
else does not compile.

To serve peers, mount the node on your gRPC server with
`node.Register(grpcServer)`. Node `b` then reaches the process as
`proc.Named[*wrapperspb.StringValue]("a", "greeter")`. Each node's
`Resolver` must list the other, because a node sends only on links it dials
itself. In production, use `AdmitTLS`, which admits only peers whose client
certificates name their nodes.

## Documentation

- [pkg.go.dev/braid.services/proc](https://pkg.go.dev/braid.services/proc):
  the API, each identifier with its contract, and runnable examples, two
  nodes among them (`Example_twoNodes`, `Example_nodeDown`).
- [docs/DESIGN.md](docs/DESIGN.md): the wire, sessions, the incarnation
  fence, admission, discovery and observability, why each is as it is, and
  what was rejected.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [spec/](spec/): the model of links and sessions, in Quint, checked with
  TLC.
- [CHANGES.md](CHANGES.md): what changed, release by release.

## License

MIT: see [LICENSE](LICENSE).
