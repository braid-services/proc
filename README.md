# proc

Erlang-style processes for Go over gRPC: goroutines with typed mailboxes,
addressed by a PID or a name, and `Send`, `Call`, `Monitor`, `Link` and
`Exit` that work the same whether the target runs in this binary or on
another node. A node is one gRPC service on a `*grpc.Server` the
application owns, beside its other services; proc opens no listener and
reads no environment.

It is the runtime of the [braid-services](https://github.com/braid-services)
organization, and nothing more: supervisors, pub/sub, the Inspector and the
other extensions are to be repositories of their own (below).

```sh
go get braid.services/proc
```

Go 1.27.1 or later: `Addr.Call` is a generic method.

**Pre-1.0.** v0.1.0 is the first release, not tagged yet. Until 1.0 a minor
release may change the API and the wire; [CHANGES.md](CHANGES.md) says what
changed and how to move. The code came from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc) v0.17.0 as a
fresh start: a new module path, package `proc`, and a wire that refuses
floatdrop/grpcproc's nodes, so the two cannot share a cluster.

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

The address `Spawn` returns carries the mailbox's type, so a send of
anything else does not compile, and `Call` types the reply as its type
argument. `node.Register(grpcServer)` mounts the node on the application's
gRPC server, where peers reach it. Another node, `b`, reaches the same
process as `proc.Named[*wrapperspb.StringValue]("a", "greeter")`, with
`Send` and `Call` as above, once each node's `Resolver` lists the other: a
node sends only on links it dials, so a reply goes back on `a`'s own link to
`b`. `AdmitTLS` admits only peers whose client certificates name their
nodes.

## What is promised

Each row is an invariant of [docs/INVARIANTS.md](docs/INVARIANTS.md), with
the tests that fail when it is broken.

| Promise | ID |
|---|---|
| Messages from one sender to one process arrive in the order they were sent, local or remote | I01 |
| A process's last message to a watcher arrives before the watcher's `Down` of it | I02 |
| Each message and call is delivered at most once; only a `LinkError` whose `Unsent` is set says it never left, and is safe to send again | I15 |
| A call is answered once, with the answer to its own request or an error | I30 |
| A monitor fires at most once, and exactly once for a target that ended, does not exist, or cannot be reached; a link fires as a monitor does, ending the linker or giving it one `Exited` | I21, I31 |
| Nothing addressed to a process of an earlier incarnation of a node reaches a process of a later one | I22 |
| A message of a type the process does not take is a dead letter, and a call of one fails with `ErrType`: never a panic in the process | I14 |
| A peer is declared down once the link it opened has ended and what came on it is dispatched, or when there is none, never for an outbound failure alone; nothing from a closed link is dispatched after its `Down` | I07, I03 |
| A node refuses links from an incarnation of a peer older than the newest it has seen, for as long as it runs | I09 |
| Replies, `Down`s, `Exited`s, monitors and exits are never refused by a link's bound or a mailbox's limit | I16 |
| No bytes a peer sends make a node panic or stall | I18 |
| A local `Send` allocates nothing and never panics; a configuration error is `NewNode`'s | I19 |
| No hook or user code runs under the node's lock or a process's | I23 |
| proc opens no listener, reads no environment, and sets nothing of the program's | I25 |

Not promised: that a message arrives (nothing is sent again, so nothing
arrives twice); that a call whose ctx ended, or that was waiting when its
node stopped, was not handled; order between different senders. `Send`
returns once the message is queued: a message to a process that does not
exist is a dead letter, not an error. Mailboxes are unbounded unless
spawned `WithMailboxLimit`, and a silent peer is noticed as fast as the
application's gRPC keepalive, or its `Membership`, allows.

## Documentation

- [pkg.go.dev/braid.services/proc](https://pkg.go.dev/braid.services/proc):
  the API, each identifier with its contract, and runnable examples, two
  nodes among them (`Example_twoNodes`, `Example_nodeDown`).
- [docs/DESIGN.md](docs/DESIGN.md): the model and why each choice was made:
  the wire, sessions, the incarnation fence, admission, discovery,
  observability; what moved out of the core, and what was rejected.
- [docs/INVARIANTS.md](docs/INVARIANTS.md): every promise, where the code
  keeps it, and the tests that fail when it breaks.
- [spec/](spec/): the model of links and sessions, in Quint, checked with
  TLC.
- [CHANGES.md](CHANGES.md): what changed, release by release, and since
  floatdrop/grpcproc v0.17.0.

## The rest of the organization

What floatdrop/grpcproc held beside its runtime moves to repositories of its
own under [github.com/braid-services](https://github.com/braid-services),
each imported as `braid.services/<name>` and ported to proc v0.1.0. They
are to come:

| Repository | What it will hold |
|---|---|
| `actor` | the handler loop, supervisors, workers |
| `pubsub` | topics that keep their last few events, reaching another node's subscribers through one relay there |
| `names` | claims of global names, and the stores that keep them |
| `inspect` | the Inspector gRPC service, with the events, queries and per-process log levels that left proc |
| `groups` | process groups across nodes |
| `cron` | jobs on crontab schedules |
| `leader` | leader election, and a singleton on the leader |
| `saga` | durable sagas behind a store, with a PostgreSQL one |
| `etcd` | a `Resolver`, a `Membership` and a names store on etcd |
| `otel` | OpenTelemetry metrics and trace propagation, as `Hooks` |
| `braidctl` | the CLI, MCP server and web UI over the Inspector |
| `protoc-gen-braid` | the protoc plugin that writes a process's address and handler from a service |

## License

MIT: see [LICENSE](LICENSE).
