// Replays with Disconnect keeping newest, for the three ways memberEvent may
// handle the newest incarnation reported gone. Run each with
// quint test --main <module> member.qnt.
module memberLifts {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  // TLC's shortest (9 steps): A's dial, under way across the lift, meets B
  // as restarted and takes its Hello's count, 0, forgetting the session the
  // lift ended; B keeps its dial, whose server end A closed.
  run memberStaleOutTest =
    init
      .then(Dial("A")).then(Dial("B"))
      .then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(MemberGone("A")).expect(s.epochs.get("A") == 1 and s.newest.get("A") == 0 and s.dialing.get("A") == 1)
      .then(ServeHello("B", 1)).then(FinishDial("A", 1)).expect(s.epochs.get("A") == 0)
      .then(ServeInstall("B", 1)).then(FinishDial("B", 2))
      .expect(not(NoStaleOut))

  // TLC's shortest Agreement violation (13 steps): B's Hello on A's link 1
  // says 1 (B ended a session), the lift comes, and link 1 goes in as a
  // restart taking A's metadata count, 0; A takes the Hello's 1.
  run memberAgreementTest =
    init
      .then(Dial("A")).then(Dial("B")).then(ServeHello("A", 2)).then(FinishDial("B", 2))
      .then(Disconnect("B")).then(ServeHello("B", 1)).expect(s.links.get(1).hello == 1)
      .then(MemberGone("B")).then(ServeInstall("B", 1))
      .then(Dial("B")).then(ServeHello("A", 3)).then(FinishDial("A", 1)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(Quiet and not(Agreement))
}

module memberDrops {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = true, MEMBER_DROP = true, MET = true, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  // The same prefix: the lift drops A's dial, so it cannot complete.
  run memberDialDroppedTest =
    init
      .then(Dial("A")).then(Dial("B"))
      .then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(MemberGone("A"))
      .expect(s.dialing.get("A") == 0 and s.links.get(1).dlr == "closed" and s.epochs.get("A") == 1)

  // TLC's shortest Agreement violation (13 steps): B's Hello on A's link 1
  // says 1 (B ended a session), the lift comes, and link 1 goes in as a
  // restart taking A's metadata count, 0; A takes the Hello's 1.
  run memberAgreementTest =
    init
      .then(Dial("A")).then(Dial("B")).then(ServeHello("A", 2)).then(FinishDial("B", 2))
      .then(Disconnect("B")).then(ServeHello("B", 1)).expect(s.links.get(1).hello == 1)
      .then(MemberGone("B")).then(ServeInstall("B", 1))
      .then(Dial("B")).then(ServeHello("A", 3)).then(FinishDial("A", 1)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(Quiet and not(Agreement))
}

module memberKeeps {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = false, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = true, MEMBER_FORGET = false, MEMBER_DROP = false, MET = true, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  // The same prefix: A's dial completes, but B is not taken as restarted, so
  // the Hello's 0 is below A's count 1 and finishDial drops the link.
  run memberKeepsCountTest =
    init
      .then(Dial("A")).then(Dial("B"))
      .then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(MemberGone("A")).expect(s.newest.get("A") == 1 and s.epochs.get("A") == 1)
      .then(ServeHello("B", 1)).then(FinishDial("A", 1))
      .expect(s.out.get("A") == 0 and s.epochs.get("A") == 1 and NoStaleOut)

  // TLC's shortest Agreement violation (13 steps): B's Hello on A's link 1
  // says 1 (B ended a session), the lift comes, and link 1 goes in as a
  // restart taking A's metadata count, 0; A takes the Hello's 1.
  run memberAgreementClosedTest =
    init
      .then(Dial("A")).then(Dial("B")).then(ServeHello("A", 2)).then(FinishDial("B", 2))
      .then(Disconnect("B")).then(ServeHello("B", 1)).expect(s.links.get(1).hello == 1)
      .then(MemberGone("B")).then(ServeInstall("B", 1))
      .then(Dial("B")).then(ServeHello("A", 3)).then(FinishDial("A", 1)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(Quiet and Agreement and s.epochs.get("B") == 1)
}
