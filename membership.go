package proc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Resolver turns a node name into an address grpc can dial. Resolve must
// return once ctx is done: that is what bounds a dial by Config.DialTimeout.
// The node calls it from the goroutines that dial, several at once.
type Resolver interface {
	Resolve(ctx context.Context, node string) (addr string, err error)
}

// Member is one incarnation of a node, as the cluster knows it.
type Member struct {
	Name        string            // the node's name
	Incarnation uint64            // 0 when the Membership does not know it
	Metadata    map[string]string // as the Membership reports it: its version or zone, say; not to be modified
}

// Membership is the cluster's authoritative view of which nodes are alive.
// Links notice a dead peer by themselves, but only as fast as keepalive
// allows and not at all behind a half-open connection; Membership (an etcd
// lease expiring, say) settles it.
type Membership interface {
	// Watch reports members joining and leaving on a channel of its own,
	// not nil, until ctx is done, then closes it. Stop waits for that, for
	// the watch of the Start that succeeded; a watch a failed Start gave up
	// is read, its events dropped, until it closes, and the next Start
	// calls Watch again meanwhile.
	Watch(ctx context.Context) (<-chan MemberEvent, error)
}

// MemberEvent is a member joining (Up) or leaving the cluster. A leaving
// member with Incarnation 0 means whichever incarnation it was; a joining
// one, an incarnation not known.
type MemberEvent struct {
	Member Member
	Up     bool
}

// ResolverFunc adapts a function to Resolver.
type ResolverFunc func(ctx context.Context, node string) (string, error)

// Resolve returns f(ctx, node).
func (f ResolverFunc) Resolve(ctx context.Context, node string) (string, error) { return f(ctx, node) }

// StaticResolver is a fixed node -> address map.
type StaticResolver map[string]string

// Resolve returns node's address, or an error for a node not in s.
func (s StaticResolver) Resolve(_ context.Context, node string) (string, error) {
	if addr, ok := s[node]; ok {
		return addr, nil
	}
	return "", fmt.Errorf("proc: unknown node %q", node)
}

// StaticMembership is a fixed cluster: the names of its nodes, the keys of
// a node -> address map. It reads no address, so the map StaticResolver
// dials by can configure both, and must then not change while a node uses
// it. Its Watch reports each node up, as whichever incarnation it is, and
// none ever leaving: Members lists every node of the map, reachable or not,
// with Incarnation 0. Links still notice a dead peer by themselves.
type StaticMembership map[string]string

// Watch reports every node of s up, in name order, and closes the channel
// once ctx is done.
func (s StaticMembership) Watch(ctx context.Context) (<-chan MemberEvent, error) {
	ch := make(chan MemberEvent, len(s)) // every event fits: nothing waits for a reader
	for _, name := range slices.Sorted(maps.Keys(s)) {
		ch <- MemberEvent{Member: Member{Name: name}, Up: true}
	}
	context.AfterFunc(ctx, unlabelled(func() { close(ch) }))
	return ch, nil
}

// watchMembership starts the node's watch of m, for Start, whose ctx bounds
// the Watch call. Stop waits for the watch (n.watched). One that ctx or
// Stop overtook is given up instead, which Stop does not wait for: it ends,
// and what it still reports is drained, with no hook run for it.
func (n *Node) watchMembership(ctx context.Context, m Membership) error {
	watching, unwatch := context.WithCancel(n.ctx)
	stop := context.AfterFunc(ctx, unlabelled(unwatch))
	events, err := m.Watch(watching)
	late := !stop()
	if err != nil {
		unwatch()
		return fmt.Errorf("proc: membership: %w", err)
	}
	watched := make(chan struct{})
	n.mu.Lock()
	stopping := n.phase != phaseOpen
	if !late && !stopping {
		n.watched = watched
	}
	n.mu.Unlock()
	if late || stopping {
		unwatch()
		go unlabelled(func() {
			for range events {
			}
		})()
		if stopping {
			return ErrNodeStopped // Stop began while this watched
		}
		return fmt.Errorf("proc: membership: %w", context.Cause(ctx))
	}
	go unlabelled(func() {
		defer close(watched)
		n.watchMembers(events)
	})()
	return nil
}

func (n *Node) watchMembers(events <-chan MemberEvent) {
	for ev := range events {
		m, up, changed := n.recordMember(ev)
		if ev.Member.Name != n.id.Name {
			n.memberEvent(ev)
		}
		if changed {
			n.memberChanged(m, up)
		}
	}
}

// recordMember keeps Members up to date: a member reported up replaces one
// of the same name, unless it is an older incarnation than the one kept or
// than the newest this node has seen (fenced, see stale), and one reported
// down goes, if it is the incarnation kept or the event says whichever. A
// member whose name or metadata cannot travel (a name as a node's, see
// Config.Name, and each key and value of the metadata valid UTF-8 and at
// most 16 KiB) is left out, so that whatever lists Members can send them. It
// returns the member listed or unlisted, if the event changed Members.
func (n *Node) recordMember(ev MemberEvent) (m Member, up, changed bool) {
	m = ev.Member
	listable := m.Name != "" && validNode(m.Name) && validMetadata(m.Metadata)
	if ev.Up && !listable {
		n.log.Warn("left a member out: its name cannot be a node's, or a key or value of its metadata is not valid UTF-8 or is over 16 KiB", "peer", wireText(m.Name))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if ev.Up && m.Incarnation != 0 && m.Incarnation < n.known(m.Name).newest {
		return Member{}, false, false // no link with it would go in
	}
	kept, ok := n.members[m.Name]
	// How the event's incarnation compares with the kept one's. An event with
	// none (0) is about whichever is kept: it counts as the same, and newer.
	newer := ok && (m.Incarnation == 0 || m.Incarnation > kept.Incarnation)
	same := ok && (m.Incarnation == 0 || m.Incarnation == kept.Incarnation)
	older := ok && !newer && !same
	switch {
	case ev.Up && !listable:
		// Not listed, but newer than what is kept: that one is gone.
		if newer {
			delete(n.members, m.Name)
			return kept, false, true
		}
	case ev.Up && !older:
		n.members[m.Name] = m
		return m, true, !ok || !sameMember(kept, m) // reported again as it is: no change
	case !ev.Up && same:
		delete(n.members, m.Name)
		return kept, false, true
	}
	return Member{}, false, false
}

// sameMember says whether two records of a member say the same.
func sameMember(a, b Member) bool {
	return a.Name == b.Name && a.Incarnation == b.Incarnation && maps.Equal(a.Metadata, b.Metadata)
}

// memberChanged announces a change to Members: m listed (up) or unlisted.
func (n *Node) memberChanged(m Member, up bool) {
	switch {
	case n.hooks == nil:
	case up:
		n.hooks.OnMemberUp(m)
	default:
		n.hooks.OnMemberDown(m)
	}
}

// Members lists the nodes Config.Membership reports up, this one among them
// once it reports it, ordered by name, each as the last incarnation reported
// up that is neither older than the one listed nor fenced (older than the
// newest this node has seen; an up with incarnation 0 replaces any), with
// the Metadata reported: what placement chooses among, by version or zone
// say. It is this node's view, as current as the Membership's events, and
// empty without a Membership. The Metadata maps are shared: do not modify
// them.
func (n *Node) Members() []Member {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return slices.SortedFunc(maps.Values(n.members), func(a, b Member) int { return cmp.Compare(a.Name, b.Name) })
}

// memberEvent drops the links to a peer that left, or that came back as a
// newer incarnation: either way, whatever crossed those links is gone. An
// older incarnation reported up is ignored, as a link from it is refused,
// even once the newest has left: Membership may be wrong that it did.
func (n *Node) memberEvent(ev MemberEvent) {
	peer := NodeID{Name: ev.Member.Name, Incarnation: ev.Member.Incarnation}
	n.mu.Lock()
	out, in, cause, stale := n.judgeMember(peer, ev.Up)
	n.mu.Unlock()
	if stale != nil {
		n.log.Warn("ignored an old incarnation reported up", "peer", peer, "err", stale)
		return
	}
	if out != nil || in != nil {
		n.linksLost(out, in, cause)
	}
}

// judgeMember is memberEvent's decision on peer, reported up or not: the
// links it takes from peer, and why, or why peer is stale. The links judged
// are the links taken, in one critical section, not ones that may have
// replaced them since. Called with n.mu held.
func (n *Node) judgeMember(peer NodeID, up bool) (out *outLink, in *inLink, cause, stale error) {
	switch newest := n.known(peer.Name).newest; {
	case !up:
		// The links with a peer are with its newest incarnation.
		if peer.Incarnation == newest || peer.Incarnation == 0 {
			cause = errors.New("left the cluster")
			out, in = n.takeLinks(peer.Name)
		}
	case peer.Incarnation == 0: // up, as whichever incarnation it is
		n.forget(peer.Name)
	default:
		if cause, stale = n.meet(peer); stale != nil {
			return nil, nil, nil, stale
		}
		n.forget(peer.Name) // it is back: dial it at once
		// A restart: the new incarnation counts its sessions from 0, not
		// from what takeLinks counted.
		if cause != nil {
			out, in = n.takeLinks(peer.Name)
			n.record(peer.Name).epochs = 0
		}
	}
	return out, in, cause, nil
}
