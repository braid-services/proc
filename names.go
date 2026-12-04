package proc

// Global addresses whichever process holds Name among the installation's
// global names (Config.Names), wherever it runs. The sender's node looks the
// name up, and the message goes to the PID it finds, as if addressed by it:
// nothing on the wire changes. A name no one holds, or a node without Names,
// is a process that does not exist: a call fails with ErrNoProc, a monitor or
// a link gets Down{noproc} with Name set to the global name, and a message is
// a dead letter. The empty Name is no name: Global{} addresses nothing, as
// the zero PID does.
//
// A message goes to the holder Names.Lookup returns at the moment it is
// sent: one sent just after the holder moved, before the node's Names knows
// it, reaches the old one, which is noproc once it has exited, and
// noconnection if its node is gone.
type Global struct{ Name string }

// String formats g as {name@global}.
func (g Global) String() string      { return "{" + g.Name + "@global}" }
func (Global) target() (PID, string) { return PID{}, "" }
func (g Global) globalName() string  { return g.Name }

// globalTarget is a Target that may be a global name: a Global, or an Addr
// made from one.
type globalTarget interface{ globalName() string }

// Names looks up the installation's global names, each held by one process
// at a time, for Global targets. The node calls Lookup from any goroutine
// that sends, several at once. proc only looks names up: who holds one is
// the store's to keep, freeing a name its holder no longer needs included.
// Node.Wait tells code on the holder's node when the holder exits; a watcher
// elsewhere may hear of the exit, by a Down, before the name is free.
type Names interface {
	// Lookup returns the process that holds name, as the store has it when
	// called: Start waits for nothing of it, so a store that loads its names
	// in the background reports a held name unheld until it has. It must not
	// block: a process's SendTo, which resolves through it, takes no ctx.
	Lookup(name string) (PID, bool)
}

// resolve turns a global name into what the node sends to: the PID that
// holds it, or nowhere, a PID of this node that no process has, so that
// delivery answers as for a process that does not exist.
func (n *Node) resolve(name string) PID {
	if names := n.cfg.Names; names != nil {
		if pid, ok := names.Lookup(name); ok {
			return pid
		}
	}
	return PID{Node: n.id.Name}
}

// resolveTarget is resolve for a Target, which it returns as a PID, along
// with the global name, or returns as it is.
func (n *Node) resolveTarget(t Target) (Target, string) {
	if g, ok := t.(globalTarget); ok {
		if name := g.globalName(); name != "" {
			return n.resolve(name), name
		}
	}
	return t, ""
}

// resolveDest is resolve for a dest.
func (n *Node) resolveDest(d dest) dest {
	if d.global != "" {
		return dest{pid: n.resolve(d.global)}
	}
	return d
}
