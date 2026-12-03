// Links and sessions between two proc nodes, A and B, as link.go and node.go
// have them. Each node sends over the link it dialed (out) and reads the one
// the peer dialed (inb); a link's two ends close, and notice, apart. See
// README.md for what each action stands for and what is left out.
//
// Symmetry is used by construction: the network actions are the same for
// both nodes, and only A monitors, calls and sends, B being the owner of
// what A reaches. A behaviour with the roles swapped is the mirror of one
// checked here.
module sessions {
  // The code as it is: COUNTS, DROP_ENDED, LAST_IN and SETTLE true, FORGET false.
  const COUNTS: bool      // session counts in the metadata and the Hello, a larger one taken (supersede)
  const DROP_ENDED: bool  // finishDial drops a link opened in a session the dialer ended since
  const LAST_IN: bool     // serveLink refuses a link numbered before the last that went in (lastIn)
  const SETTLE: bool      // a link goes in only once no teardown is under way (settled)
  const FORGET: bool      // Disconnect forgets the newest incarnation, as v0.17.0 did
  // What A asks of B: one monitor, one call, or MSGS messages.
  const WATCH: bool
  const CALL: bool
  const MSGS: int
  const MAX_LINKS: int
  const MAX_INC: int

  // One gRPC stream, dialed by `from` to its peer. srv, the server's end:
  // unused, new (request sent), hello (Hello sent, held in serveLink), open
  // (in n.in), closed. dlr, the dialer's end: unused, dialing, open (in
  // n.out), closed. broken: the stream broke under both ends, and what was
  // in flight is lost. lo..hi: A's messages on it, not yet dispatched.
  type Link = {
    from: str, fromInc: int, toInc: int,
    meta: int, hello: int, seq: int,
    srv: str, dlr: str, broken: bool,
    lo: int, hi: int,
  }

  // A's monitor of a process on B: placed (the request on A's link via),
  // recorded (B holds the watcher), sent (the Down on B's link down),
  // delivered, fired (A declared B down: Down{noconnection}), dropped (B's
  // session ended first and dropped the watcher), gone (A restarted).
  type Watch = { st: str, via: int, down: int }

  // A's call of a process on B: pending (in n.pending, the request on via),
  // received (B's process holds it), replied (the reply on B's link ans),
  // answered, failed (A declared B down), lost (B restarted holding it),
  // gone (A restarted).
  type Call = { st: str, via: int, ans: int }

  type State = {
    inc: str -> int,
    epochs: str -> int,
    newest: str -> int,
    out: str -> int,
    inb: str -> int,
    dialing: str -> int,
    disc: str -> bool,        // dialOp.disconnected
    settling: str -> int,     // teardowns decided and not yet carried out
    hellos: str -> int,       // n.hellos
    lastInInc: str -> int,    // n.lastIn
    lastInN: str -> int,
    links: int -> Link,
    next: int,
    watch: Watch,
    call: Call,
    // Ghosts for I01: messages A sent, the last B's process got, from which
    // incarnation of A and over which link; whether one came out of order,
    // and whether order was ever kept across two links.
    sent: int,
    gotInc: int,
    gotN: int,
    gotLink: int,
    misordered: bool,
    crossed: bool,
    // Ghost for witnesses: a stream ended before its Hello went out.
    helloFailed: bool,
  }

  pure val NODES = Set("A", "B")
  pure def peer(n: str): str = if (n == "A") "B" else "A"
  pure def max2(a: int, b: int): int = if (a > b) a else b
  pure val LINKS = 1.to(MAX_LINKS)

  pure val Unused: Link = {
    from: "", fromInc: 0, toInc: 0, meta: 0, hello: -1, seq: 0,
    srv: "unused", dlr: "unused", broken: false, lo: 1, hi: 0,
  }
  // Both ends closed: nothing reads it again. Link 0 is one, so a reference
  // to a link that died can be 0.
  pure val Dead: Link = { ...Unused, hello: 0, srv: "closed", dlr: "closed" }

  var s: State

  // ---------- helpers ----------

  pure def closeDlr(ls: int -> Link, k: int): int -> Link =
    if (k == 0) ls else ls.setBy(k, l => { ...l, dlr: "closed" })

  pure def closeSrv(ls: int -> Link, k: int): int -> Link =
    if (k == 0) ls else ls.setBy(k, l => { ...l, srv: "closed" })

  // Both ends open and the stream whole.
  pure def alive(st: State, k: int): bool = {
    val l = st.links.get(k)
    l.srv == "open" and l.dlr == "open" and not(l.broken)
  }

  // What is on k will never be read: its server end closed, or it broke.
  pure def gone(st: State, k: int): bool = {
    val l = st.links.get(k)
    l.srv == "closed" or l.broken
  }

  // The server end of k is n's inbound link and still reads.
  pure def reads(st: State, n: str, k: int): bool =
    k != 0 and st.inb.get(n) == k and not(st.links.get(k).broken)

  // takeLinks: both links with the peer leave n.out and n.in and close, one
  // more session is counted, and a teardown is under way (settling) until
  // linksLost declares the peer down.
  pure def takeLinks(st: State, n: str): State =
    if (st.out.get(n) == 0 and st.inb.get(n) == 0) st
    else {
      ...st,
      links: st.links.closeDlr(st.out.get(n)).closeSrv(st.inb.get(n)),
      out: st.out.set(n, 0),
      inb: st.inb.set(n, 0),
      epochs: st.epochs.setBy(n, e => e + 1),
      settling: st.settling.setBy(n, c => c + 1),
    }

  // supersede: meet the peer's incarnation (newest), and drop the links of
  // an older one, of a session the peer says it ended, or, with replace, an
  // inbound link it replaces; take the peer's count on a restart or an
  // ended session. dropped says it took links, so its caller lets go of
  // n.mu and judges again once they are settled.
  pure def supersede(st: State, n: str, peerInc: int, session: int, replace: bool): { st: State, dropped: bool } = {
    val restarted = peerInc > st.newest.get(n)
    val ended = COUNTS and not(restarted) and session > st.epochs.get(n)
    val why = restarted or ended or (replace and st.inb.get(n) != 0)
    val had = st.out.get(n) != 0 or st.inb.get(n) != 0
    val st1 = { ...st, newest: st.newest.set(n, max2(peerInc, st.newest.get(n))) }
    val st2 = if (why) takeLinks(st1, n) else st1
    val st3 = if (COUNTS and (restarted or ended)) { ...st2, epochs: st2.epochs.set(n, session) } else st2
    { st: st3, dropped: why and had }
  }

  // nodeDown, from linksLost or outLost: n's pending calls to the peer fail,
  // its monitors of the peer's processes fire, and the peer's watches of its
  // processes are dropped. A call B's process holds is kept: it replies over
  // whatever link it finds.
  pure def nodeDown(st: State, n: str): State = {
    ...st,
    watch:
      if (n == "A" and st.watch.st.in(Set("placed", "recorded", "sent", "dropped"))) { ...st.watch, st: "fired" }
      else if (n == "B" and st.watch.st == "recorded") { ...st.watch, st: "dropped" }
      else st.watch,
    call:
      if (n == "A" and st.call.st.in(Set("pending", "received", "replied", "lost"))) { ...st.call, st: "failed" }
      else st.call,
  }

  // ---------- normal form ----------
  //
  // Each state is brought to a normal form that forgets what no action and
  // no property reads again, so states that differ only there are one:
  // a link with both ends closed becomes Dead, and a reference to it 0; a
  // field is cleared once the ends that read it have moved on; lastIn and
  // n.hellos start over when no inbound link is held, since every Hello to
  // come is numbered after every one before.

  pure def normLink(l: Link): Link =
    if (l.srv == "closed" and l.dlr == "closed") Dead
    else if (l.srv == "unused") l
    else {
      val reading = l.srv.in(Set("new", "hello", "open"))
      val dialing = l.dlr == "dialing"
      val queued = reading and l.lo <= l.hi
      {
        ...l,
        fromInc: if (reading) l.fromInc else 0,
        toInc: if (l.dlr.in(Set("dialing", "open"))) l.toInc else 0,
        meta: if (l.srv.in(Set("new", "hello"))) l.meta else 0,
        hello: if (dialing or l.srv == "hello") l.hello else 0,
        seq: if (l.srv == "hello") l.seq else 0,
        broken: if (l.srv == "closed" and not(dialing)) false else l.broken,
        lo: if (queued) l.lo else 1,
        hi: if (queued) l.hi else 0,
      }
    }

  // An inbound link of n is held in serveLink, its Hello sent.
  pure def held(ls: int -> Link, n: str): bool =
    LINKS.exists(k => ls.get(k).from == peer(n) and ls.get(k).srv == "hello")

  pure def norm(st: State): State = {
    val ls = st.links.keys().mapBy(k => normLink(st.links.get(k)))
    val gotLive =
      (st.sent < MSGS and st.gotInc == st.inc.get("A"))
        or LINKS.exists(k => ls.get(k).lo <= ls.get(k).hi and ls.get(k).fromInc == st.gotInc)
    val w = st.watch
    val c = st.call
    {
      ...st,
      links: ls,
      disc: NODES.mapBy(n => st.disc.get(n) and st.dialing.get(n) != 0),
      hellos: NODES.mapBy(n => if (held(ls, n)) st.hellos.get(n) else 0),
      lastInInc: NODES.mapBy(n => if (held(ls, n)) st.lastInInc.get(n) else 0),
      lastInN: NODES.mapBy(n => if (held(ls, n)) st.lastInN.get(n) else 0),
      watch: {
        st: w.st,
        via: if (w.st == "placed" and ls.get(w.via) != Dead) w.via else 0,
        down: if (w.st == "sent" and ls.get(w.down) != Dead) w.down else 0,
      },
      call: {
        st: c.st,
        via: if (c.st == "pending" and ls.get(c.via) != Dead) c.via else 0,
        ans: if (c.st == "replied" and ls.get(c.ans) != Dead) c.ans else 0,
      },
      gotInc: if (gotLive) st.gotInc else 0,
      gotN: if (gotLive) st.gotN else 0,
      gotLink: if (gotLive and st.gotLink == st.inb.get("B")) st.gotLink else 0,
    }
  }

  action go(st: State): bool = s' = norm(st)

  action init = s' = {
    inc: NODES.mapBy(_ => 1),
    epochs: NODES.mapBy(_ => 0),
    newest: NODES.mapBy(_ => 0),
    out: NODES.mapBy(_ => 0),
    inb: NODES.mapBy(_ => 0),
    dialing: NODES.mapBy(_ => 0),
    disc: NODES.mapBy(_ => false),
    settling: NODES.mapBy(_ => 0),
    hellos: NODES.mapBy(_ => 0),
    lastInInc: NODES.mapBy(_ => 0),
    lastInN: NODES.mapBy(_ => 0),
    links: 0.to(MAX_LINKS).mapBy(k => if (k == 0) Dead else Unused),
    next: 1,
    watch: { st: "none", via: 0, down: 0 },
    call: { st: "none", via: 0, ans: 0 },
    sent: 0,
    gotInc: 0,
    gotN: 0,
    gotLink: 0,
    misordered: false,
    crossed: false,
    helloFailed: false,
  }

  // ---------- links and sessions ----------

  // getOut, dialFor and dial: a send with no link and no dial under way
  // dials; the metadata carries the count as the dial reads it.
  action Dial(n: str): bool = all {
    s.out.get(n) == 0,
    s.dialing.get(n) == 0,
    s.next <= MAX_LINKS,
    go({
      ...s,
      links: s.links.set(s.next, {
        ...Unused,
        from: n, fromInc: s.inc.get(n), meta: if (COUNTS) s.epochs.get(n) else 0,
        srv: "new", dlr: "dialing",
      }),
      dialing: s.dialing.set(n, s.next),
      disc: s.disc.set(n, false),
      next: s.next + 1,
    }),
  }

  // serveLink up to its Hello: a stale incarnation is refused; otherwise
  // the Hello says the larger of the two counts, its own taken as 0 for an
  // incarnation it has not met, and is numbered (n.hellos).
  action ServeHello(m: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      l.from == peer(m),
      l.srv == "new",
      not(l.broken),
      if (l.fromInc < s.newest.get(m)) go({ ...s, links: s.links.closeSrv(k) })
      else {
        val ours = if (l.fromInc > s.newest.get(m)) 0 else s.epochs.get(m)
        val seq = s.hellos.get(m) + 1
        go({
          ...s,
          links: s.links.set(k, {
            ...l, srv: "hello", toInc: s.inc.get(m), seq: seq,
            hello: if (COUNTS) max2(ours, l.meta) else 0,
          }),
          hellos: s.hellos.set(m, seq),
        })
      },
    }
  }

  // serveLink returning when stream.Send of its Hello fails: the stream
  // broke, or its dialer gave up, before the Hello went out.
  action ServeHelloFails(m: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      l.from == peer(m),
      l.srv == "new",
      l.broken or l.dlr == "closed",
      go({ ...s, links: s.links.closeSrv(k), helloFailed: true }),
    }
  }

  // serveLink after its Hello, one turn of its loop once nothing is
  // settling: a link numbered before the last that went in from the same
  // incarnation is refused, ending the session first if it is still the
  // one its Hello named (errUnread); a stale incarnation is refused;
  // supersede, and if it dropped links the link waits and is judged again;
  // otherwise it goes in.
  action ServeInstall(m: str, k: int): bool = {
    val l = s.links.get(k)
    val behind =
      LAST_IN and s.lastInInc.get(m) == l.fromInc and s.lastInN.get(m) > l.seq
        and l.fromInc >= s.newest.get(m)
    all {
      l.from == peer(m),
      l.srv == "hello",
      not(SETTLE) or s.settling.get(m) == 0,
      if (behind) {
        val st = if (s.inb.get(m) != 0 and s.epochs.get(m) == l.hello) takeLinks(s, m) else s
        go({ ...st, links: st.links.closeSrv(k) })
      } else if (l.fromInc < s.newest.get(m)) {
        go({ ...s, links: s.links.closeSrv(k) })
      } else {
        val r = supersede(s, m, l.fromInc, l.meta, true)
        if (r.dropped) go(r.st)
        else go({
          ...r.st,
          inb: r.st.inb.set(m, k),
          lastInInc: if (LAST_IN) r.st.lastInInc.set(m, l.fromInc) else r.st.lastInInc,
          lastInN: if (LAST_IN) r.st.lastInN.set(m, l.seq) else r.st.lastInN,
          links: r.st.links.setBy(k, x => { ...x, srv: "open" }),
        })
      },
    }
  }

  // A dial given up: its link closes at the dialer's end.
  pure def dropDial(st: State, n: str): State =
    { ...st, links: st.links.closeDlr(st.dialing.get(n)), dialing: st.dialing.set(n, 0) }

  // finishDial with the Hello in hand, one turn of admit's loop once
  // nothing is settling: a stale incarnation is refused; supersede without
  // replace, and if it dropped links the dial waits and is judged again;
  // then the link is dropped if Disconnect came during the dial, or if this
  // node ended the session it was opened in (errSessionEnded); otherwise
  // it goes in.
  action FinishDial(n: str): bool = {
    val k = s.dialing.get(n)
    val l = s.links.get(k)
    all {
      k != 0,
      l.hello >= 0,
      not(SETTLE) or s.settling.get(n) == 0,
      if (l.toInc < s.newest.get(n)) go(dropDial(s, n))
      else {
        val r = supersede(s, n, l.toInc, l.hello, false)
        if (r.dropped) go(r.st)
        else if (r.st.disc.get(n) or (DROP_ENDED and l.hello < r.st.epochs.get(n))) go(dropDial(r.st, n))
        else go({
          ...r.st,
          out: r.st.out.set(n, k),
          links: r.st.links.setBy(k, x => { ...x, dlr: "open" }),
          dialing: r.st.dialing.set(n, 0),
        })
      },
    }
  }

  // dial failing: no Hello, as the server refused it or the stream broke.
  action DialFail(n: str): bool = {
    val k = s.dialing.get(n)
    val l = s.links.get(k)
    all {
      k != 0,
      l.broken or (l.hello < 0 and l.srv == "closed"),
      go(dropDial(s, n)),
    }
  }

  // A partition, or any break, under one link still read or still dialing.
  action Break(k: int): bool = {
    val l = s.links.get(k)
    all {
      not(l.broken),
      l.srv.in(Set("new", "hello", "open")) or l.dlr == "dialing",
      go({ ...s, links: s.links.setBy(k, x => { ...x, broken: true }) }),
    }
  }

  // outLost: the outbound link ended. The peer is declared down only if no
  // inbound link is left: a teardown, counted, until linksLost runs.
  action OutNotice(n: str): bool = {
    val k = s.out.get(n)
    all {
      k != 0,
      gone(s, k),
      {
        val st = { ...s, out: s.out.set(n, 0), links: s.links.closeDlr(k) }
        if (s.inb.get(n) == 0) go({
          ...st,
          epochs: st.epochs.setBy(n, e => e + 1),
          settling: st.settling.setBy(n, c => c + 1),
        })
        else go(st)
      },
    }
  }

  // inLost: the inbound link ended, its dialer gone or the stream broken;
  // both links go.
  action InNotice(m: str): bool = {
    val k = s.inb.get(m)
    val l = s.links.get(k)
    all {
      k != 0,
      l.dlr == "closed" or l.broken,
      go(takeLinks(s, m)),
    }
  }

  // linksLost (and outLost's down case) after the links are taken: peerDown,
  // then settle.
  action LinksLost(n: str): bool = all {
    s.settling.get(n) > 0,
    go({ ...nodeDown(s, n), settling: s.settling.setBy(n, c => c - 1) }),
  }

  // Disconnect: the links taken, a dial under way marked to be dropped. It
  // keeps newest; with FORGET it forgets it, as v0.17.0 did.
  action Disconnect(n: str): bool = all {
    s.out.get(n) != 0 or s.inb.get(n) != 0 or (s.dialing.get(n) != 0 and not(s.disc.get(n)))
      or (FORGET and s.newest.get(n) != 0),
    {
      val st = takeLinks(s, n)
      go({
        ...st,
        disc: if (st.dialing.get(n) != 0) st.disc.set(n, true) else st.disc,
        newest: if (FORGET) st.newest.set(n, 0) else st.newest,
      })
    },
  }

  // memberEvent, Membership reporting the peer's newest incarnation gone,
  // rightly or not: its links are taken. newest is kept, and a dial goes on.
  action MemberGone(n: str): bool = all {
    s.newest.get(n) != 0,
    s.out.get(n) != 0 or s.inb.get(n) != 0,
    go(takeLinks(s, n)),
  }

  // A new incarnation: a fresh process with fresh state; every stream the
  // old one had closes at its end.
  action Restart(n: str): bool = all {
    s.inc.get(n) < MAX_INC,
    go({
      ...s,
      inc: s.inc.setBy(n, i => i + 1),
      epochs: s.epochs.set(n, 0),
      newest: s.newest.set(n, 0),
      out: s.out.set(n, 0),
      inb: s.inb.set(n, 0),
      dialing: s.dialing.set(n, 0),
      disc: s.disc.set(n, false),
      settling: s.settling.set(n, 0),
      hellos: s.hellos.set(n, 0),
      lastInInc: s.lastInInc.set(n, 0),
      lastInN: s.lastInN.set(n, 0),
      links: LINKS.fold(s.links, (ls, k) =>
        if (ls.get(k).from == n) ls.closeDlr(k)
        else if (ls.get(k).from == peer(n)) ls.closeSrv(k)
        else ls),
      watch:
        if (n == "A" and not(s.watch.st.in(Set("none", "delivered", "fired")))) { ...s.watch, st: "gone" }
        else if (n == "B" and s.watch.st == "recorded") { ...s.watch, st: "dropped" }
        else s.watch,
      call:
        if (n == "A" and not(s.call.st.in(Set("none", "answered", "failed")))) { ...s.call, st: "gone" }
        else if (n == "B" and s.call.st == "received") { ...s.call, st: "lost" }
        else s.call,
      gotInc: if (n == "B") 0 else s.gotInc,
      gotN: if (n == "B") 0 else s.gotN,
      gotLink: if (n == "B") 0 else s.gotLink,
    }),
  }

  // ---------- a monitor (placeWatch, deliverMonitor, down, deliverDown) ----------

  // placeWatch: once getOut returned A's link, the watch is recorded and its
  // request sent on it.
  action PlaceWatch: bool = all {
    WATCH,
    s.watch.st == "none",
    s.out.get("A") != 0,
    go({ ...s, watch: { ...s.watch, st: "placed", via: s.out.get("A") } }),
  }

  // deliverMonitor: B dispatches the request from its inbound link.
  action RecordWatch: bool = all {
    s.watch.st == "placed",
    reads(s, "B", s.watch.via),
    go({ ...s, watch: { ...s.watch, st: "recorded" } }),
  }

  // The watched process exits: down routes its Down over B's link.
  action SendDown: bool = all {
    s.watch.st == "recorded",
    s.out.get("B") != 0,
    go({ ...s, watch: { ...s.watch, st: "sent", down: s.out.get("B") } }),
  }

  // deliverDown: A dispatches the Down from its inbound link.
  action DeliverDown: bool = all {
    s.watch.st == "sent",
    reads(s, "A", s.watch.down),
    go({ ...s, watch: { ...s.watch, st: "delivered" } }),
  }

  // ---------- a call (callRemote, deliver, reply, deliverReply) ----------

  // callRemote: once getOut returned A's link, the call goes in n.pending
  // and its request on the link.
  action CallRemote: bool = all {
    CALL,
    s.call.st == "none",
    s.out.get("A") != 0,
    go({ ...s, call: { ...s.call, st: "pending", via: s.out.get("A") } }),
  }

  // deliver: B dispatches the call to its process.
  action ReceiveCall: bool = all {
    s.call.st == "pending",
    reads(s, "B", s.call.via),
    go({ ...s, call: { ...s.call, st: "received" } }),
  }

  // reply: B's process answers; route takes whatever link B has.
  action Reply: bool = all {
    s.call.st == "received",
    s.out.get("B") != 0,
    go({ ...s, call: { ...s.call, st: "replied", ans: s.out.get("B") } }),
  }

  // deliverReply: A dispatches the reply; takePending answers the call.
  action DeliverReply: bool = all {
    s.call.st == "replied",
    reads(s, "A", s.call.ans),
    go({ ...s, call: { ...s.call, st: "answered" } }),
  }

  // ---------- messages (send, dispatch, deliver) ----------

  // A's process sends the next message over A's link.
  action Send: bool = {
    val k = s.out.get("A")
    val m = s.sent + 1
    all {
      s.sent < MSGS,
      k != 0,
      go({
        ...s,
        sent: m,
        links: s.links.setBy(k, l => if (l.lo <= l.hi) { ...l, hi: m } else { ...l, lo: m, hi: m }),
      }),
    }
  }

  // B dispatches the next message on its inbound link to its process.
  action DeliverMsg: bool = {
    val k = s.inb.get("B")
    val l = s.links.get(k)
    val same = s.gotInc == l.fromInc and s.gotN > 0
    all {
      reads(s, "B", k),
      l.lo <= l.hi,
      go({
        ...s,
        links: s.links.set(k, { ...l, lo: l.lo + 1 }),
        gotInc: l.fromInc,
        gotN: l.lo,
        gotLink: k,
        misordered: s.misordered or (same and l.lo <= s.gotN),
        crossed: s.crossed or (same and l.lo > s.gotN and s.gotLink != k),
      }),
    }
  }

  action step = {
    nondet n = NODES.oneOf()
    nondet k = LINKS.oneOf()
    any {
      Dial(n),
      ServeHello(n, k),
      ServeHelloFails(n, k),
      ServeInstall(n, k),
      FinishDial(n),
      DialFail(n),
      Break(k),
      OutNotice(n),
      InNotice(n),
      LinksLost(n),
      Disconnect(n),
      MemberGone(n),
      Restart(n),
      PlaceWatch,
      RecordWatch,
      SendDown,
      DeliverDown,
      CallRemote,
      ReceiveCall,
      Reply,
      DeliverReply,
      Send,
      DeliverMsg,
    }
  }

  // ---------- properties ----------

  // Both links of the session up at both ends, no dial under way.
  def Quiet: bool = NODES.forall(n =>
    s.dialing.get(n) == 0 and alive(s, s.out.get(n)) and alive(s, s.inb.get(n)))

  // The two ends agree on the count whenever the session is quiet.
  // Guards I08.
  val Agreement: bool = Quiet implies s.epochs.get("A") == s.epochs.get("B")

  // n.out and n.in hold open ends of streams n dialed and the peer dialed,
  // and a stream open at both ends joins the two nodes' incarnations now.
  val Consistent: bool = NODES.forall(n => {
    val o = s.links.get(s.out.get(n))
    val i = s.links.get(s.inb.get(n))
    (s.out.get(n) != 0 implies o.dlr == "open" and o.from == n)
      and (s.inb.get(n) != 0 implies i.srv == "open" and i.from == peer(n))
  }) and LINKS.forall(k => {
    val l = s.links.get(k)
    alive(s, k) implies l.fromInc == s.inc.get(l.from) and l.toInc == s.inc.get(peer(l.from))
  })

  // No node keeps an outbound link whose server end the peer closed while it
  // reads a live inbound link from the peer: what it sends for its session
  // would go where the peer no longer reads.
  val NoStaleOut: bool = NODES.forall(n => {
    val k = s.out.get(n)
    not(k != 0 and s.links.get(k).srv == "closed" and alive(s, s.inb.get(n)))
  })

  // A node's links are with the newest incarnation of the peer it has seen.
  // Guards I09.
  val Fenced: bool = NODES.forall(n => {
    val i = s.inb.get(n)
    val o = s.out.get(n)
    (i != 0 implies s.links.get(i).fromInc == s.newest.get(n))
      and (o != 0 implies s.links.get(o).toInc == s.newest.get(n))
  })

  // No link is on its way in, either way: none can end a session.
  def NoneComing: bool = LINKS.forall(k => not(s.links.get(k).srv.in(Set("new", "hello"))))

  // A's session with B will not end by itself: no teardown of it is under
  // way; its link to B is alive, so B reads on; its link from B is alive or
  // absent, so A notices nothing; and no link is on its way in.
  def Stuck: bool =
    s.settling.get("A") == 0
      and alive(s, s.out.get("A"))
      and (s.inb.get("A") == 0 or alive(s, s.inb.get("A")))
      and NoneComing

  // The monitor will hear nothing from B: its request or its Down is on a
  // link never read again, or B dropped the watcher.
  def WatchLost: bool =
    (s.watch.st == "placed" and gone(s, s.watch.via))
      or (s.watch.st == "sent" and gone(s, s.watch.down))
      or s.watch.st == "dropped"

  // I21 (d6dade0's symptom): a monitor that hears nothing from B fires once
  // A's session with B ends; it is never left with a session that stays up.
  // Guards I21.
  val NoLostDown: bool = not(WatchLost and Stuck)

  // The call will hear nothing from B: its request or its reply is on a
  // link never read again, or B restarted holding it.
  def CallLost: bool =
    (s.call.st == "pending" and gone(s, s.call.via))
      or (s.call.st == "replied" and gone(s, s.call.ans))
      or s.call.st == "lost"

  // I30: a pending call gets its answer or an error, never neither: one
  // that hears nothing from B fails once A's session with B ends.
  // Guards I30.
  val NoLostCall: bool = not(CallLost and Stuck)

  // I01: messages from A's process reach B's in the order sent.
  // Guards I01.
  val InOrder: bool = not(s.misordered)

  val Safety: bool = Agreement and Consistent and NoStaleOut and Fenced and NoLostDown and NoLostCall and InOrder

  // ---------- witnesses: states each property must reach ----------

  val QuietAfterEnd: bool = Quiet and s.epochs.get("A") > 0
  val QuietAfterRestart: bool = Quiet and NODES.exists(n => s.inc.get(n) > 1)
  // NoStaleOut's premise but the dialer's end of the inbound link: a link
  // the peer gave up, while the inbound one is still read.
  val OutGivenUp: bool = NODES.exists(n => {
    val k = s.out.get(n)
    k != 0 and s.links.get(k).srv == "closed" and reads(s, n, s.inb.get(n))
  })
  // Fenced's: a link from an incarnation older than one met, held.
  val HeldStale: bool = LINKS.exists(k => {
    val l = s.links.get(k)
    l.srv == "hello" and l.fromInc < s.newest.get(peer(l.from))
  })
  // NoLostDown's and NoLostCall's: an answer lost while A's link to B is
  // alive, so that only something else can end the session.
  val DownLost: bool = s.watch.st == "sent" and gone(s, s.watch.down) and alive(s, s.out.get("A"))
  val DownDelivered: bool = s.watch.st == "delivered"
  val MonitorFired: bool = s.watch.st == "fired"
  val ReplyLost: bool = s.call.st == "replied" and gone(s, s.call.ans) and alive(s, s.out.get("A"))
  val CallAnswered: bool = s.call.st == "answered"
  val CallFailed: bool = s.call.st == "failed"
  // The same lost answers after a stream ended before its Hello, with no
  // link left on its way in: below such an end, Stuck can still hold.
  val DownLostAfterHelloFailed: bool = s.helloFailed and DownLost and NoneComing
  val ReplyLostAfterHelloFailed: bool = s.helloFailed and ReplyLost and NoneComing
  // InOrder's: order kept across two links, and a link with messages held
  // behind one numbered later that went in (lastIn refuses it).
  val OrderAcrossLinks: bool = s.crossed
  val HeldBehind: bool = LINKS.exists(k => {
    val l = s.links.get(k)
    l.from == "A" and l.srv == "hello" and l.lo <= l.hi
      and s.lastInInc.get("B") == l.fromInc and s.lastInN.get("B") > l.seq
  })
  // A link held behind one numbered later, in the session its Hello named:
  // refusing it ends the session (errUnread).
  val UnreadEnds: bool = LINKS.exists(k => {
    val l = s.links.get(k)
    l.from == "A" and l.srv == "hello"
      and s.lastInInc.get("B") == l.fromInc and s.lastInN.get("B") > l.seq
      and s.inb.get("B") != 0 and s.epochs.get("B") == l.hello
  })
}

// The code as it is, for each thing A asks of B.
module watches {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).*
}
module calls {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = false, CALL = true, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).*
}
module messages {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = false, CALL = false, MSGS = 2, MAX_LINKS = 3, MAX_INC = 2).*
}

// Bugs fixed before, each of which must fail.
// d6dade0: no session counts on either end.
module noCounts {
  import sessions(COUNTS = false, DROP_ENDED = false, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).*
}
// 89c2f72: no lastIn.
module noLastIn {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = false, SETTLE = true, FORGET = false, WATCH = false, CALL = false, MSGS = 2, MAX_LINKS = 3, MAX_INC = 2).*
}
// No wait for settling: a new link goes in while a teardown is under way.
module noSettling {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = false, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).*
}
// S1, v0.17.0: Disconnect forgets the newest incarnation.
module forgetNewest {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = true, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).*
}
