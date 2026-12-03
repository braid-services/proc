# Changes

Each release says what broke and how to move, what was added, and what was
fixed. A change to the wire says whether nodes of the last release and the
new one can share a cluster.

## v0.1.0 (unreleased)

The first release of `braid.services/proc`: Erlang-style processes for Go
over gRPC, with typed mailboxes, and `Send`, `Call`, `Monitor`, `Link` and
`Exit` that work the same whether the target runs in this binary or on
another node.

It is pre-1.0: a minor release may break the API or the wire, and its notes
say how to move. Nodes speak protocol version 1, the service
`braid.proc.v1.Node`.

```sh
go get braid.services/proc@v0.1.0
```

A node's name is printable ASCII with no space at either end, at most 16
KiB: the handshake carries it as gRPC metadata, which takes nothing else,
so `NewNode` refuses another name, rather than start a node that cannot
dial.

[pkg.go.dev/braid.services/proc](https://pkg.go.dev/braid.services/proc)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.
