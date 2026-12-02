# proc

Erlang-style processes for Go over gRPC: typed mailboxes, `Send`, `Call`,
`Monitor`, `Link` and `Exit`, the same whether the target runs in this binary
or on another node.

This is the runtime of the
[braid-services](https://github.com/braid-services) organization, imported
as `braid.services/proc`, moving here from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc) v0.17.0 as a fresh
start: a new module path, package `proc`, and a wire protocol that refuses
the old one's nodes. Nothing here is usable yet; [PLAN.md](PLAN.md) says what
comes and in what order.
