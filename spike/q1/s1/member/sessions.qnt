// Sessions between two grpcproc nodes, as floatdrop/grpcproc v0.17.0 counts
// them (link.go: dial, serveLink, supersede, admit, finishDial, outLost,
// inLost, takeLinks; node.go: Disconnect, memberEvent). Two nodes, one link
// per direction, each a gRPC stream the dialer opens; a link's two ends close
// and notice apart. Not modelled: settling, lastIn (89c2f72), backoff, and of
// Membership all but the newest incarnation reported gone (MEMBER).
//
// COUNT and DROP_ENDED are the two halves of d6dade0: the session count in
// the dialer's metadata and the server's Hello, taken on a larger count; and
// finishDial dropping a link opened in a session the dialer ended since.
module sessions {
  const COUNT: bool
  const DROP_ENDED: bool
  const FORGET: bool  // Disconnect forgets the newest incarnation, as v0.17.0 does
  const REFUSE_HELD: bool  // a lift records the last Hello sent; an inbound link whose Hello is no later is refused
  const REFUSE_END: bool  // refusing a held link ends the session first if a link is left and the counts match its Hello
  const END_ANY: bool  // with REFUSE_END, the refusal ends the session (count + 1) whatever links are left
  const LIFT_MAX: bool  // after a lift, until an incarnation is met, the Hello and the count taken are the larger one
  const MONO: bool  // the count never goes down: the Hello says max(own, dialer's), a restart takes max(own, peer's)
  const MEMBER: bool  // Membership may report the newest incarnation gone: takeLinks, and
  const MEMBER_FORGET: bool  // it lifts the fence (forgets newest), as memberEvent does today
  const MEMBER_DROP: bool  // it drops a dial under way, as Disconnect does
  const MET: bool  // ghost for witnesses: the newest incarnation met, never forgotten
  const MAX_LINKS: int
  const MAX_INC: int

  // srv, the server's end: unused, new (request sent), hello (Hello sent),
  // open (in n.in), closed. dlr, the dialer's end: dialing, open (in n.out),
  // closed. broken: the stream broke under both ends.
  type Link = {
    from: str, to: str, fromInc: int, toInc: int,
    meta: int, hello: int, seq: int,
    srv: str, dlr: str, broken: bool,
  }

  // One monitor, placed by `by` over its outbound link `via`, of a process on
  // the other node: placed, recorded (by the owner), sent (its Down is on the
  // owner's outbound link `down`), delivered, fired (the watcher's session
  // ended: Down{noconnection}), dropped (the owner's session ended before
  // the Down), gone (the watcher restarted).
  type Watch = { st: str, by: str, via: int, down: int }

  type State = {
    inc: str -> int,
    epochs: str -> int,
    newest: str -> int,
    hellos: str -> int,
    lift: str -> int,
    met: str -> int,
    lifted: str -> bool,
    out: str -> int,
    inb: str -> int,
    dialing: str -> int,
    links: int -> Link,
    next: int,
    watch: Watch,
  }

  pure val NODES = Set("A", "B")
  pure def peer(n: str): str = if (n == "A") "B" else "A"
  pure def max2(a: int, b: int): int = if (a > b) a else b

  pure val NoLink: Link = {
    from: "", to: "", fromInc: 0, toInc: 0, meta: 0, hello: -1, seq: 0,
    srv: "unused", dlr: "unused", broken: false,
  }

  var s: State

  // Helpers on links.

  pure def closeDlr(ls: int -> Link, k: int): int -> Link =
    if (k == 0) ls else ls.setBy(k, l => { ...l, dlr: "closed" })

  pure def closeSrv(ls: int -> Link, k: int): int -> Link =
    if (k == 0) ls else ls.setBy(k, l => { ...l, srv: "closed" })

  // Both ends open and the stream whole.
  pure def alive(st: State, k: int): bool = {
    val l = st.links.get(k)
    l.srv == "open" and l.dlr == "open" and not(l.broken)
  }

  // The session of the watch's owner or watcher ended at n.
  pure def watchEnded(w: Watch, n: str): Watch =
    if (w.by == n and w.st.in(Set("placed", "recorded", "sent", "dropped"))) { ...w, st: "fired" }
    else if (w.by == peer(n) and w.st == "recorded") { ...w, st: "dropped" }
    else w

  // takeLinks and linksLost: both links go, the session has ended, one more
  // is counted, and the peer is declared down.
  pure def takeLinks(st: State, n: str): State =
    if (st.out.get(n) == 0 and st.inb.get(n) == 0) st
    else {
      ...st,
      links: st.links.closeDlr(st.out.get(n)).closeSrv(st.inb.get(n)),
      out: st.out.set(n, 0),
      inb: st.inb.set(n, 0),
      epochs: st.epochs.setBy(n, e => e + 1),
      watch: watchEnded(st.watch, n),
    }

  // supersede's judgement, with the loop folded into one step: refuse a stale
  // incarnation (None), drop the links of an older one or of a session the
  // peer says it ended (or, with replace, an inbound link from it), and take
  // the peer's count.
  pure def supersede(st: State, n: str, peerInc: int, session: int, replace: bool): State = {
    val restarted = peerInc > st.newest.get(n)
    val ended = COUNT and not(restarted) and session > st.epochs.get(n)
    val st1 = {
      ...st,
      newest: st.newest.set(n, max2(peerInc, st.newest.get(n))),
      met: if (MET) st.met.set(n, max2(peerInc, st.met.get(n))) else st.met,
    }
    val st2 = if (restarted or ended or (replace and st.inb.get(n) != 0)) takeLinks(st1, n) else st1
    val taken =
      if (MONO) max2(st.epochs.get(n), session)
      else if (LIFT_MAX and st.lifted.get(n)) max2(st2.epochs.get(n), session)
      else session
    val st3 = if (LIFT_MAX) { ...st2, lifted: st2.lifted.set(n, false) } else st2
    if (COUNT and (restarted or ended)) { ...st3, epochs: st3.epochs.set(n, taken) } else st3
  }

  action init = s' = {
    inc: NODES.mapBy(_ => 1),
    epochs: NODES.mapBy(_ => 0),
    newest: NODES.mapBy(_ => 0),
    hellos: NODES.mapBy(_ => 0),
    lift: NODES.mapBy(_ => 0),
    met: NODES.mapBy(_ => 0),
    lifted: NODES.mapBy(_ => false),
    out: NODES.mapBy(_ => 0),
    inb: NODES.mapBy(_ => 0),
    dialing: NODES.mapBy(_ => 0),
    links: 0.to(MAX_LINKS).mapBy(_ => NoLink),
    next: 1,
    watch: { st: "none", by: "", via: 0, down: 0 },
  }

  // getOut and dial: a send with no outbound link dials, its metadata
  // carrying the count as the dial reads it.
  action Dial(n: str): bool = all {
    s.out.get(n) == 0,
    s.dialing.get(n) == 0,
    s.next <= MAX_LINKS,
    s' = {
      ...s,
      links: s.links.set(s.next, {
        from: n, to: peer(n), fromInc: s.inc.get(n), toInc: 0,
        meta: s.epochs.get(n), hello: -1, seq: 0,
        srv: "new", dlr: "dialing", broken: false,
      }),
      dialing: s.dialing.set(n, s.next),
      next: s.next + 1,
    },
  }

  // serveLink up to its Hello: a stale incarnation is refused, otherwise the
  // Hello says the larger of the two counts, its own taken as 0 for an
  // incarnation it has not met. With REFUSE_HELD the Hello is numbered as it
  // is judged (n.hellos).
  action ServeHello(m: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      l.to == m,
      l.srv == "new",
      not(l.broken),
      s' = if (l.fromInc < s.newest.get(m)) {
        ...s, links: s.links.closeSrv(k),
      } else {
        val ours = if (l.fromInc > s.newest.get(m) and not(MONO) and not(LIFT_MAX and s.lifted.get(m))) 0 else s.epochs.get(m)
        val seq = if (REFUSE_HELD) s.hellos.get(m) + 1 else 0
        {
          ...s,
          links: s.links.set(k, { ...l, srv: "hello", toInc: s.inc.get(m), hello: if (COUNT) max2(ours, l.meta) else 0, seq: seq }),
          hellos: s.hellos.set(m, seq),
        }
      },
    }
  }

  // serveLink after the Hello: a link whose Hello came no later than the lift
  // is refused (REFUSE_HELD), with REFUSE_END after takeLinks if a link with
  // the peer is left and the count is still the Hello's; a stale incarnation
  // is refused; otherwise supersede with replace, then the link goes in.
  action ServeInstall(m: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      l.to == m,
      l.srv == "hello",
      s' = if (REFUSE_HELD and l.seq <= s.lift.get(m)) {
        val st =
          if (REFUSE_END and (s.inb.get(m) != 0 or s.out.get(m) != 0) and s.epochs.get(m) == l.hello) takeLinks(s, m)
          else if (REFUSE_END and END_ANY and s.epochs.get(m) == l.hello) { ...s, epochs: s.epochs.setBy(m, e => e + 1) }
          else s
        { ...st, links: st.links.closeSrv(k) }
      } else if (l.fromInc < s.newest.get(m)) {
        ...s, links: s.links.closeSrv(k),
      } else {
        val st = supersede(s, m, l.fromInc, l.meta, true)
        {
          ...st,
          inb: st.inb.set(m, k),
          links: st.links.setBy(k, x => { ...x, srv: "open" }),
        }
      },
    }
  }

  // finishDial with the Hello in hand: admit (supersede without replace),
  // then drop the link if this node ended the session it was opened in.
  action FinishDial(n: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      s.dialing.get(n) == k,
      l.hello >= 0,
      s' = if (l.toInc < s.newest.get(n)) {
        ...s,
        links: s.links.closeDlr(k),
        dialing: s.dialing.set(n, 0),
      } else {
        val st = supersede(s, n, l.toInc, l.hello, false)
        if (DROP_ENDED and l.hello < st.epochs.get(n)) {
          ...st,
          links: st.links.closeDlr(k),
          dialing: st.dialing.set(n, 0),
        } else {
          ...st,
          out: st.out.set(n, k),
          links: st.links.setBy(k, x => { ...x, dlr: "open" }),
          dialing: st.dialing.set(n, 0),
        }
      },
    }
  }

  // A dial that gets no Hello: refused, or the stream broke first.
  action DialFail(n: str, k: int): bool = {
    val l = s.links.get(k)
    all {
      s.dialing.get(n) == k,
      l.broken or (l.hello < 0 and l.srv == "closed"),
      s' = { ...s, links: s.links.closeDlr(k), dialing: s.dialing.set(n, 0) },
    }
  }

  // A partition, or any break, under one link.
  action Break(k: int): bool = {
    val l = s.links.get(k)
    all {
      l.srv != "unused",
      not(l.broken),
      l.srv != "closed" or l.dlr != "closed",
      s' = { ...s, links: s.links.setBy(k, x => { ...x, broken: true }) },
    }
  }

  // outLost: the outbound link ended; the peer is down only if no inbound
  // link is left.
  action OutNotice(n: str): bool = {
    val k = s.out.get(n)
    val l = s.links.get(k)
    all {
      k != 0,
      l.srv == "closed" or l.broken,
      s' = {
        val st = { ...s, out: s.out.set(n, 0), links: s.links.closeDlr(k) }
        if (s.inb.get(n) == 0) {
          ...st,
          epochs: st.epochs.setBy(n, e => e + 1),
          watch: watchEnded(st.watch, n),
        } else st
      },
    }
  }

  // inLost: the inbound link ended; both links go.
  action InNotice(m: str): bool = {
    val k = s.inb.get(m)
    val l = s.links.get(k)
    all {
      k != 0,
      l.dlr == "closed" or l.broken,
      s' = takeLinks(s, m),
    }
  }

  // Disconnect: links taken, the newest incarnation forgotten (and, with
  // REFUSE_HELD, the lift recorded), a dial under way dropped.
  action Disconnect(n: str): bool = all {
    // Enabled whenever it changes anything: with no link it still forgets and lifts.
    s.out.get(n) != 0 or s.inb.get(n) != 0 or s.dialing.get(n) != 0
      or (FORGET and s.newest.get(n) != 0) or (REFUSE_HELD and s.lift.get(n) != s.hellos.get(n)),
    s' = {
      val st = takeLinks(s, n)
      {
        ...st,
        newest: if (FORGET) st.newest.set(n, 0) else st.newest,
        lift: if (REFUSE_HELD) st.lift.set(n, st.hellos.get(n)) else st.lift,
        lifted: if (LIFT_MAX and FORGET) st.lifted.set(n, true) else st.lifted,
        links: st.links.closeDlr(s.dialing.get(n)),
        dialing: st.dialing.set(n, 0),
      }
    },
  }

  // memberEvent, Membership reporting the peer's newest incarnation gone
  // (rightly or not): links taken; with MEMBER_FORGET the fence lifted, with
  // MEMBER_DROP a dial under way dropped.
  action MemberGone(n: str): bool = all {
    MEMBER,
    s.newest.get(n) != 0,
    s' = {
      val st = takeLinks(s, n)
      {
        ...st,
        newest: if (MEMBER_FORGET) st.newest.set(n, 0) else st.newest,
        lift: if (REFUSE_HELD and MEMBER_FORGET) st.lift.set(n, st.hellos.get(n)) else st.lift,
        lifted: if (LIFT_MAX and MEMBER_FORGET) st.lifted.set(n, true) else st.lifted,
        links: if (MEMBER_DROP) st.links.closeDlr(s.dialing.get(n)) else st.links,
        dialing: if (MEMBER_DROP) st.dialing.set(n, 0) else st.dialing,
      }
    },
  }

  // A new incarnation: a fresh process, every link of the old one closed.
  action Restart(n: str): bool = all {
    s.inc.get(n) < MAX_INC,
    s' = {
      ...s,
      inc: s.inc.setBy(n, i => i + 1),
      epochs: s.epochs.set(n, 0),
      newest: s.newest.set(n, 0),
      hellos: s.hellos.set(n, 0),
      lift: s.lift.set(n, 0),
      met: s.met.set(n, 0),
      lifted: s.lifted.set(n, false),
      out: s.out.set(n, 0),
      inb: s.inb.set(n, 0),
      dialing: s.dialing.set(n, 0),
      links: s.links.keys().fold(s.links, (ls, k) =>
        if (ls.get(k).from == n) ls.closeDlr(k)
        else if (ls.get(k).to == n) ls.closeSrv(k)
        else ls),
      watch:
        if (s.watch.by == n and s.watch.st != "none") { ...s.watch, st: "gone" }
        else if (s.watch.by == peer(n) and s.watch.st == "recorded") { ...s.watch, st: "dropped" }
        else s.watch,
    },
  }

  // A process on n monitors one on the peer, the request going over n's
  // outbound link.
  action PlaceWatch(n: str): bool = all {
    s.watch.st == "none",
    s.out.get(n) != 0,
    s' = { ...s, watch: { st: "placed", by: n, via: s.out.get(n), down: 0 } },
  }

  // The owner reads the request from its inbound link.
  action RecordWatch(o: str): bool = all {
    s.watch.st == "placed",
    o == peer(s.watch.by),
    s.inb.get(o) == s.watch.via,
    s.links.get(s.watch.via).srv == "open",
    not(s.links.get(s.watch.via).broken),
    s' = { ...s, watch: { ...s.watch, st: "recorded" } },
  }

  // The watched process exits: its Down goes over the owner's outbound link.
  action SendDown(o: str): bool = all {
    s.watch.st == "recorded",
    o == peer(s.watch.by),
    s.out.get(o) != 0,
    s' = { ...s, watch: { ...s.watch, st: "sent", down: s.out.get(o) } },
  }

  // The watcher reads the Down from its inbound link, once that link is in.
  action DeliverDown(w: str): bool = all {
    s.watch.st == "sent",
    w == s.watch.by,
    s.inb.get(w) == s.watch.down,
    s.links.get(s.watch.down).srv == "open",
    not(s.links.get(s.watch.down).broken),
    s' = { ...s, watch: { ...s.watch, st: "delivered" } },
  }

  action step = {
    nondet n = NODES.oneOf()
    nondet k = 1.to(MAX_LINKS).oneOf()
    any {
      Dial(n),
      ServeHello(n, k),
      ServeInstall(n, k),
      FinishDial(n, k),
      DialFail(n, k),
      Break(k),
      OutNotice(n),
      InNotice(n),
      Disconnect(n),
      MemberGone(n),
      Restart(n),
      PlaceWatch(n),
      RecordWatch(n),
      SendDown(n),
      DeliverDown(n),
    }
  }

  // Both links of the session up at both ends, nothing in flight.
  def Quiet: bool = NODES.forall(n =>
    s.dialing.get(n) == 0 and alive(s, s.out.get(n)) and alive(s, s.inb.get(n)))

  // The two ends agree on the count whenever the session is quiet.
  val Agreement: bool = Quiet implies s.epochs.get("A") == s.epochs.get("B")

  // A live outbound link is the peer's current inbound one.
  val Consistent: bool = NODES.forall(n =>
    alive(s, s.out.get(n)) implies s.inb.get(peer(n)) == s.out.get(n))

  // No node keeps an outbound link whose server end the peer closed (it took
  // the session's links, or restarted) while it reads a live inbound link
  // from the peer: that inbound link was opened after the peer gave the
  // outbound one up, and what the node sends for its session would go where
  // the peer no longer reads. A link that merely broke is not given up: the
  // peer has yet to notice.
  val NoStaleOut: bool = NODES.forall(n => {
    val k = s.out.get(n)
    not(k != 0 and s.links.get(k).srv == "closed" and alive(s, s.inb.get(n)))
  })

  // The Down is on a link whose server end will never read it.
  def DownLost: bool = {
    val l = s.links.get(s.watch.down)
    s.watch.st == "sent" and (l.srv == "closed" or l.broken)
  }

  // d6dade0's symptom: a Down lost while the watcher's session, on the link
  // its watch went over, stays up with nothing left to end it: no inbound
  // link, and none on its way in.
  val NoLostDown: bool = {
    val w = s.watch.by
    not(
      DownLost
      and s.out.get(w) == s.watch.via
      and alive(s, s.watch.via)
      and s.inb.get(w) == 0
      and 1.to(MAX_LINKS).forall(k => not(s.links.get(k).to == w and s.links.get(k).srv.in(Set("new", "hello")))))
  }

  val Safety: bool = Agreement and Consistent and NoStaleOut and NoLostDown

  // Witnesses: each must be violated, or the property it guards is vacuous.
  val NeverQuiet: bool = not(Quiet)
  val NeverQuietAfterEnd: bool = not(Quiet and s.epochs.get("A") > 0)
  val NeverQuietAfterRestart: bool = not(Quiet and NODES.exists(n => s.inc.get(n) > 1))
  val NeverDelivered: bool = s.watch.st != "delivered"
  val NeverLost: bool = not(DownLost)
  val NeverFired: bool = s.watch.st != "fired"
  // The escape hatch (needs MET): an inbound link from an incarnation older
  // than one met before goes in, which only a lift of the fence allows.
  val NeverOlderIn: bool = NODES.forall(n => {
    val k = s.inb.get(n)
    not(k != 0 and s.links.get(k).fromInc < s.met.get(n))
  })
}

// Today's protocol: both halves of d6dade0.
module fixed {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}

// Today's protocol, but Disconnect keeps the newest incarnation it has seen.
module keepNewest {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}

// Before d6dade0: no counts at all.
module unfixed {
  import sessions(COUNT = false, DROP_ENDED = false, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}

// Counts, but finishDial keeps a link opened in a session it ended since.
module countOnly {
  import sessions(COUNT = true, DROP_ENDED = false, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}

// Witnesses (defined in sessions): each must be violated, or the property it
// guards is vacuous.
module witnesses {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}

// Three links, few enough for TLC to finish: the bugs above need three.
module fixed3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module keepNewest3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}

// v0.17.0 with the lift recorded: Disconnect still forgets the newest
// incarnation, and refuses the inbound links whose Hello came before.
module refuseHeld3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module refuseHeld {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}
// refuseHeld, and refusing a held link ends the session first when a link
// is left and the count is the one its Hello carried.
module refuseHeldEnd3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module refuseHeldEnd {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}
// Each, and Membership reporting the newest incarnation gone.
module refuseHeldMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module refuseHeldEndMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
// Witnesses for each, the escape hatch (NeverOlderIn) among them.
module witnessesRefuseHeld {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesRefuseHeldEnd {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
// keepNewest3 with the ghost: NeverOlderIn must hold, as nothing lifts the fence.
module hatchKeepNewest3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}

// refuseHeldEnd, the refusal ending the session even with no link left, and
// after a lift the larger count kept until an incarnation is met.
module endAnyMax3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = true, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module endAnyMax {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = true, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}
module endAnyMaxMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = true, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesEndAnyMax {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = true, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}

// Counts that never go down, with the fence lifted as v0.17.0 does.
module mono3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = true, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module monoMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = true, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module mono {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = true, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).*
}
module witnessesMono {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = true, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
// Counts that never go down, held links refused, the refusal ending the session.
module monoRefuse3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = false, MONO = true, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module monoRefuseMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = false, MONO = true, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesMonoRefuse {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = false, MONO = true, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}

// Disconnect keeps newest (keepNewest). Membership as memberEvent does today:
// it lifts the fence, takes the links, keeps a dial under way.
module keepNewestMember3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
// As above, and memberEvent drops a dial under way, as Disconnect does.
module keepNewestMemberDrop3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = true, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
// memberEvent keeps newest too: it only takes the links.
module keepNewestMemberKeep3 {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = false, MEMBER_DROP = false, MET = false, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesKeepNewestMember {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesKeepNewestMemberDrop {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = true, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
module witnessesKeepNewestMemberKeep {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = false, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).*
}
