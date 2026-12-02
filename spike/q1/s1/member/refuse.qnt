// Replays against the two proposed fixes: refuseHeld (module refuse) and
// refuseHeldEnd (module refuseEnd). Run each with
// quint test --main <module> refuse.qnt.
module refuse {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 4, MAX_INC = 2).* from "./sessions"

  // v0.17.0's trace (replay.qnt): the held link from incarnation 1 is now
  // refused, and B's next link tells A the session ended.
  run originalClosedTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 1)).then(ServeHello("B", 2))
      .then(FinishDial("A", 2)).then(ServeInstall("B", 2))
      .then(Disconnect("B")).then(ServeInstall("B", 1))
      .expect(s.links.get(1).srv == "closed" and s.inb.get("B") == 0)
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(NoStaleOut and s.out.get("A") == 0)

  // TLC's shortest (9 steps): the lift finds no link, so the count stays;
  // the held link is refused after A installed it; B's dial carries the same
  // count, so A keeps the refused link.
  run heldNoLinkTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A", 1))
      .then(Disconnect("B")).expect(s.epochs.get("B") == 0)
      .then(Dial("B")).then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(ServeInstall("B", 1)).expect(s.links.get(1).srv == "closed")
      .then(FinishDial("B", 2))
      .expect(not(NoStaleOut))

  run heldNoLinkLostDownTest =
    heldNoLinkTest
      .then(PlaceWatch("B")).then(RecordWatch("A")).then(SendDown("A"))
      .expect(not(NoLostDown))

  // The coordinator's scenario: a teardown first (B's count 1), then A's
  // link 2 gets a Hello with that count and is held; the lift takes nothing;
  // B's link 3 goes in first; the Down goes on link 2, then refused unread.
  run teardownHoleTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A", 1)).then(ServeInstall("B", 1))
      .then(Break(1)).then(InNotice("B")).then(OutNotice("A"))
      .expect(s.epochs.get("A") == 1 and s.epochs.get("B") == 1)
      .then(Dial("A")).then(ServeHello("B", 2)).then(FinishDial("A", 2))
      .then(Disconnect("B")).expect(s.epochs.get("B") == 1)
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3)).then(FinishDial("B", 3))
      .then(PlaceWatch("B")).then(RecordWatch("A")).then(SendDown("A"))
      .then(ServeInstall("B", 2))
      .expect(not(NoLostDown))

  // A link of A's dead incarnation 1, in flight at the lift, is numbered
  // after it: it goes in as a restart (the escape hatch) and B takes its
  // count, 0, forgetting the session the lift ended.
  run inFlightTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 2)).then(FinishDial("A", 2)).then(ServeInstall("B", 2))
      .then(Disconnect("B")).expect(s.epochs.get("B") == 1)
      .then(ServeHello("B", 1)).then(ServeInstall("B", 1))
      .expect(s.inb.get("B") == 1 and s.epochs.get("B") == 0 and not(NeverOlderIn))
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(not(NoStaleOut))

  run inFlightLostDownTest =
    inFlightTest
      .then(PlaceWatch("B")).then(RecordWatch("A")).then(SendDown("A"))
      .expect(not(NoLostDown))
}

module refuseEnd {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 4, MAX_INC = 2).* from "./sessions"

  // TLC's shortest, unchanged: when B refuses link 1 it has no link (its
  // dial is under way), so nothing is ended.
  run heldNoLinkTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A", 1))
      .then(Disconnect("B"))
      .then(Dial("B")).then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(ServeInstall("B", 1)).expect(s.epochs.get("B") == 0)
      .then(FinishDial("B", 2))
      .expect(not(NoStaleOut))

  run heldNoLinkLostDownTest =
    heldNoLinkTest
      .then(PlaceWatch("B")).then(RecordWatch("A")).then(SendDown("A"))
      .expect(not(NoLostDown))

  // The coordinator's scenario is closed: B holds link 3 and the count is
  // link 2's Hello's, so refusing link 2 ends the session and the monitor fires.
  run teardownHoleClosedTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A", 1)).then(ServeInstall("B", 1))
      .then(Break(1)).then(InNotice("B")).then(OutNotice("A"))
      .then(Dial("A")).then(ServeHello("B", 2)).then(FinishDial("A", 2))
      .then(Disconnect("B"))
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3)).then(FinishDial("B", 3))
      .then(PlaceWatch("B")).then(RecordWatch("A")).then(SendDown("A"))
      .then(ServeInstall("B", 2))
      .expect(s.watch.st == "fired" and s.epochs.get("B") == 2 and NoLostDown and NoStaleOut)

  // The in-flight link is not a refusal: unchanged.
  run inFlightTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 2)).then(FinishDial("A", 2)).then(ServeInstall("B", 2))
      .then(Disconnect("B"))
      .then(ServeHello("B", 1)).then(ServeInstall("B", 1))
      .expect(s.epochs.get("B") == 0 and not(NeverOlderIn))
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(not(NoStaleOut))
}

module refuseEndAnyMax {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = true, REFUSE_END = true, END_ANY = true, LIFT_MAX = true, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 4, MAX_INC = 2).* from "./sessions"

  // Refusing link 1 counts one more though no link is left; B's dial, opened
  // before, then hears a smaller count and is dropped (finishDial).
  run heldNoLinkClosedTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A", 1))
      .then(Disconnect("B"))
      .then(Dial("B")).then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(ServeInstall("B", 1)).expect(s.epochs.get("B") == 1)
      .then(FinishDial("B", 2))
      .expect(s.out.get("B") == 0 and s.dialing.get("B") == 0 and NoStaleOut)

  // The late link of incarnation 1 still goes in (the escape hatch), but the
  // count is kept: B's next link tells incarnation 2 its session ended.
  run inFlightClosedTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 2)).then(FinishDial("A", 2)).then(ServeInstall("B", 2))
      .then(Disconnect("B"))
      .then(ServeHello("B", 1)).then(ServeInstall("B", 1))
      .expect(s.inb.get("B") == 1 and s.epochs.get("B") == 1 and not(NeverOlderIn))
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3))
      .expect(s.out.get("A") == 0)
      .then(FinishDial("B", 3))
      .expect(NoStaleOut and s.epochs.get("A") == s.epochs.get("B"))
}
