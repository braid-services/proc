<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# proc

[![CI](https://github.com/braid-services/proc/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/proc/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/proc/actions/workflows/ci.yml)

Erlang-style processes for Go over gRPC: goroutines with typed mailboxes,
addressed by a PID or a name. `Send`, `Call`, `Monitor`, `Link` and `Exit`
work the same whether the target runs in this binary or on another node. A
node is one gRPC service on a `*grpc.Server` the application owns; proc
opens no listener and reads no environment.

```sh
go get braid.services/proc
```

Go 1.27.1 or later: `Addr.Call` is a generic method.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire;
[CHANGES.md](CHANGES.md) says what changed and how to move.

## Example

A node, a process that answers, and a call to it:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"braid.services/proc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func main() {
	ctx := context.Background()
	node, err := proc.NewNode(proc.Config{Name: "a"})
	if err != nil {
		log.Fatal(err)
	}
	defer node.Stop(ctx)

	greeter, err := node.Spawn(func(p *proc.Process[*wrapperspb.StringValue]) error {
		for {
			m, err := p.Receive()
			if err != nil {
				return err
			}
			m.Reply(wrapperspb.String("hello, "+m.Body.GetValue()), nil)
		}
	})
	if err != nil {
		log.Fatal(err)
	}

	reply, err := greeter.Call[*wrapperspb.StringValue](ctx, node, wrapperspb.String("world"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(reply.GetValue())
}
```

It prints `hello, world`. `Spawn` returns an address typed by the process's
mailbox, so a `Call` with any other message does not compile.

A node alone needs only its name. For two nodes, list each in the other's
`Resolver`, say who may link in with `Admit`, and serve each on a gRPC
server: `procserver.Start(ctx, cfg, listener)` makes the server, serves the
node on it and stops the two in order, and `node.Register(server)` mounts a
node on a server the program has already. Node `b` then calls a process
spawned on `a` with `proc.WithName("greeter")` at
`proc.Named[*wrapperspb.StringValue]("a", "greeter")`. `AdmitAll` trusts
whoever can reach the server, and a node with peers must have an `Admit`;
it is where a node checks them, by their TLS client certificates
for instance, as `Config`'s mutual-TLS example does.

## Documentation

- [braid.services/docs](https://braid.services/docs): the guide, from a
  [quick start](https://braid.services/docs/quickstart) to running a cluster.
- [pkg.go.dev/braid.services/proc](https://pkg.go.dev/braid.services/proc):
  the API, each identifier with its contract, and runnable examples, two
  nodes among them (`Example_twoNodes`, `Example_nodeDown`), and
  [procserver](https://pkg.go.dev/braid.services/proc/procserver)'s.
- [docs/DESIGN.md](docs/DESIGN.md): the wire, sessions, the incarnation
  fence, admission, discovery and observability, why each is as it is, and
  what was rejected.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [spec/](spec/): the model of links and sessions, in Quint, checked with
  TLC.
- [CHANGES.md](CHANGES.md): what changed, release by release.
- [RELEASING.md](RELEASING.md): how a release is made.

## License

MIT: see [LICENSE](LICENSE).
