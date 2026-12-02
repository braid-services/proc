// The trace TLC found against today's protocol, replayed step by step.
module replay {
  import sessions(COUNT = true, DROP_ENDED = true, FORGET = true, REFUSE_HELD = false, REFUSE_END = false, END_ANY = false, LIFT_MAX = false, MONO = false, MEMBER = false, MEMBER_FORGET = true, MEMBER_DROP = false, MET = false, MAX_LINKS = 4, MAX_INC = 2).* from "./sessions"

  run staleOutTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 1)).then(ServeHello("B", 2))
      .then(FinishDial("A", 2)).then(ServeInstall("B", 2))
      .then(Disconnect("B")).then(ServeInstall("B", 1))
      .then(Dial("B")).then(ServeHello("A", 3)).then(ServeInstall("A", 3))
      .then(FinishDial("B", 3))
      .expect(not(NoStaleOut))

  run lostDownTest =
    staleOutTest
      .then(PlaceWatch("B")).expect(s.watch.st == "placed")
      .then(RecordWatch("A")).expect(s.watch.st == "recorded")
      .then(SendDown("A")).expect(DownLost)
      .expect(not(NoLostDown))
}
