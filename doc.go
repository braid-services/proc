// Package proc gives goroutines Erlang-style processes over gRPC: typed
// mailboxes, Send, Call, Monitor, Link and Exit, the same whether the target
// runs in this binary or on another node.
//
// # Nodes
//
// A [Node] hosts processes and links to the other nodes, its peers. The
// program builds it with [NewNode], registers it on a gRPC server of its own
// ([Node.Register]), starts it and stops it: the package opens no listener
// and reads no environment; braid.services/proc/procserver does all of
// that around a listener the program opened. [Config.Resolver] turns a
// peer's name into an address to dial, and [Config.Admit] says which peers
// may link in: with none, a node knows no peer and lets none in.
//
// A node is known by its name, and each start of it by its incarnation
// ([Config.Incarnation]), which must grow from one start to the next: a node
// refuses links from an incarnation of a peer older than the newest it has
// seen, so that a replaced instance that still runs cannot take the links of
// the one that replaced it. Two nodes talk over two gRPC streams, one each
// way, each opened when one node first sends the other anything. A peer is
// declared down when the stream from it ends (or, with none from it, the
// stream to it), when [Node.Disconnect] drops its links, when the
// Membership reports it gone, or when it comes back as a newer incarnation:
// what depended on it then hears so.
//
// # Processes
//
// A process is a goroutine with a mailbox, started by [Node.Spawn], and a
// [PID] that names it anywhere in the cluster: its node, the node's
// incarnation, and a number. It takes what is queued for it with
// [Process.Receive], one item at a time, on its own goroutine, and ends when
// its function returns. Its exit reason is the one it was asked to exit
// with, if it was, or else [ReasonNormal] for a nil error and, mostly, the
// text of another ([Node.Spawn] has the rest). A send never waits for a slow
// process: a mailbox is unbounded, and one that [WithMailboxLimit] bounds
// refuses what it has no room for, as a dead letter.
//
// A process's [Process.Context] carries the process, and a message's
// [Msg.Context] its sender and metadata too, so code handed only a context
// reaches them with [Self] and [Sender]: braid.services/actor hands its
// handlers nothing else.
//
// # Addresses
//
// An [Addr] is a PID, a name a process holds on its node ([WithName],
// [Named]), or a [Global] name, together with the type of message the
// process takes, so that the compiler checks every send. Types do not travel:
// the receiving node checks each message again, and one of another type is a
// dead letter ([ReasonType]), never a panic in the process.
//
// # Send and Call
//
// [Addr.Send] queues a message and returns; a message to a process that does
// not exist is a dead letter, not an error. [Addr.Call] sends a request and
// waits for its [Msg.Reply], or for ctx to end. Both work from the node or
// from a process, to a process of this node or of a peer:
//
//	sum, err := adder.Call[*wrapperspb.Int64Value](ctx, node, wrapperspb.Int64(2))
//
// # Monitors, links and exits
//
// [Process.Monitor] asks for a [Down] when another process ends: with its exit
// reason, with [ReasonNoProc] if it does not exist, or with
// [ReasonNoConnection] if its node cannot be reached. [Process.Link] ends the
// linking process in each of those cases, or, if it traps exits
// ([Process.SetTrapExit]), gives it an [Exited] message instead.
// [Process.Exit] and [Node.Exit] ask a process to end, which it does when its
// function returns. [Node.Wait] waits, from outside any process, for a
// process of this node to end.
//
// # Global names
//
// A [Global] addresses whichever process holds a name among the
// installation's, wherever it runs: [Config.Names] looks the name up at each
// send. The package only looks names up; holding and freeing them is the
// business of the store behind [Names].
//
// # Guarantees
//
//   - I01: messages from one sender to one process arrive in the order they
//     were sent, whether the process is local or remote.
//   - I02: a process's last message to a watcher arrives before the
//     watcher's Down of that process.
//   - I15: each message and each call is delivered at most once.
//   - I21: a monitor fires at most once, and exactly once for a target that
//     ended, does not exist, or cannot be reached.
//
// Delivery itself is not guaranteed. A message queued on a link that breaks
// is lost, and its sender is not told: Send's nil error says only that the
// message was handed to a mailbox or a link, or dropped as a dead letter. A
// call that ends with its ctx, is waiting when its node stops, or whose link
// breaks once it was written may have been handled.
// Nothing orders the messages of two senders, or those of one sender to two
// processes.
//
// # Errors
//
// Errors are matched with errors.Is against the sentinels ([ErrNoProc],
// [ErrNoConnection], [ErrType], ...), or read with errors.As: a [*LinkError]
// says which peer could not be reached, a [*RemoteError] carries a handler's
// error, and an [*ExitError], from Receive, the reason a process is asked to
// exit.
//
// Any error of Send means the message was not sent. A call's error proves
// that the request never left this node only when it is a *LinkError whose
// Unsent is set (I15): such a call is safe to make again. Any other error of
// a call, ctx's included, may come after the callee handled the request.
//
// # Further reading
//
// [docs/DESIGN.md] is the model behind the package and the reasons for its
// choices; [docs/INVARIANTS.md] lists every promise by the ID this
// documentation cites it by (I01, ...), with the code that keeps it and the
// tests that fail without it.
// [braid.services/proc/proctest] runs a cluster inside one test binary,
// partitions and crashes included.
//
// [docs/DESIGN.md]: https://github.com/braid-services/proc/blob/main/docs/DESIGN.md
// [docs/INVARIANTS.md]: https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md
package proc
