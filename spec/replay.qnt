// The traces of the variants, replayed step by step with Quint's own
// evaluator: each against the variant, where it breaks a property, and
// against the code as it is, where it does not. Run with
// quint test --backend typescript --main <module> replay.qnt, for each module.

// The code as it is, with a monitor.
module replayWatches {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  // The noCounts trace: B's Hello on A's new link says the session A ended,
  // so B ends it too, and drops the link A closed before anything goes on it.
  run noCountsClosedTest =
    init
      .then(Dial("B")).then(ServeHello("A", 1)).then(FinishDial("B")).then(ServeInstall("A", 1))
      .then(Disconnect("A")).then(LinksLost("A"))
      .expect(s.epochs.get("A") == 1 and s.links.get(1).srv == "closed" and s.out.get("B") == 1)
      .then(Dial("A")).then(ServeHello("B", 2))
      .expect(s.links.get(2).meta == 1 and s.links.get(2).hello == 1)
      .then(ServeInstall("B", 2))
      .expect(s.out.get("B") == 0 and s.settling.get("B") == 1 and s.links.get(2).srv == "hello")
      .then(LinksLost("B")).then(ServeInstall("B", 2)).then(FinishDial("A"))
      .expect(s.inb.get("B") == 2 and s.out.get("A") == 2 and s.epochs.get("B") == 1)
      .then(PlaceWatch).then(RecordWatch)
      .then(Dial("B")).then(ServeHello("A", 3)).then(FinishDial("B")).then(ServeInstall("A", 3))
      .then(SendDown).then(DeliverDown)
      .expect(s.watch.st == "delivered" and Safety)

  // forgetNewest's trace: the link of B's replaced incarnation, held at A
  // across Disconnect, is refused, as A keeps the newest incarnation it
  // met; B's next link tells A's new link that the session ended.
  run forgetNewestClosedTest =
    init
      .then(Dial("B")).then(Restart("B")).then(Dial("B"))
      .then(ServeHello("A", 1)).then(ServeHello("A", 2))
      .then(FinishDial("B")).then(ServeInstall("A", 2))
      .then(Disconnect("A")).then(LinksLost("A"))
      .expect(s.newest.get("A") == 2 and s.epochs.get("A") == 1)
      .then(ServeInstall("A", 1))
      .expect(s.links.get(1).srv == "closed" and s.inb.get("A") == 0)
      .then(Dial("A")).then(ServeHello("B", 3))
      .expect(s.links.get(3).hello == 1)
      .then(ServeInstall("B", 3)).then(LinksLost("B")).then(ServeInstall("B", 3))
      .then(FinishDial("A"))
      .expect(NoStaleOut and s.out.get("B") == 0 and s.epochs.get("A") == 1 and s.epochs.get("B") == 1)

  // TLC's trace found with Disconnect forgetting newest: A's dial,
  // reaching B's replaced incarnation and marked by Disconnect, is refused
  // as stale, so the count stays; B, whose link A closed, learns from A's
  // next link that the session ended.
  run forgetNewestDialClosedTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(Restart("B"))
      .then(Dial("B")).then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(Disconnect("A")).then(LinksLost("A"))
      .then(FinishDial("A"))
      .expect(s.dialing.get("A") == 0 and s.newest.get("A") == 2 and s.epochs.get("A") == 1)
      .then(Dial("A")).then(ServeHello("B", 3)).then(FinishDial("A"))
      .then(PlaceWatch).then(FinishDial("B")).then(ServeInstall("B", 3))
      .expect(s.out.get("B") == 0 and s.settling.get("B") == 1 and s.epochs.get("B") == 1)

  // The noSettling trace: B's teardown of A's first incarnation is under
  // way when the second's link comes in, which waits for it, so B records
  // the new watch only after the old session's nodeDown.
  run settlingWaitsTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 1)).then(ServeInstall("B", 1)).then(InNotice("B"))
      .then(ServeHello("B", 2)).then(FinishDial("A")).then(PlaceWatch)
      .expect(s.settling.get("B") == 1)
      .then(LinksLost("B")).then(ServeInstall("B", 2)).then(RecordWatch)
      .expect(s.watch.st == "recorded" and Safety)

  // TLC's DownLostAfterHelloFailed: A's first stream breaks before its
  // Hello, and B's serveLink returns, so it leaves new; later B's Down is
  // lost on a link that broke, with nothing on its way in, and only A's
  // notice of that link ends the session and fires the monitor.
  run helloFailsTest =
    init
      .then(Dial("A")).then(Break(1)).then(DialFail("A"))
      .then(Dial("A")).then(Dial("B")).then(ServeHello("A", 3)).then(Break(3)).then(ServeInstall("A", 3))
      .then(ServeHelloFails("B", 1))
      .expect(s.links.get(1) == Dead and s.helloFailed)
      .then(FinishDial("B")).then(ServeHello("B", 2)).then(FinishDial("A"))
      .then(PlaceWatch).then(ServeInstall("B", 2)).then(RecordWatch).then(SendDown)
      .expect(DownLostAfterHelloFailed and not(Stuck) and NoLostDown)
      .then(InNotice("A")).then(LinksLost("A"))
      .expect(s.watch.st == "fired")

  // A monitor that hears nothing fires when the session ends: B restarts
  // holding the watcher, and A's link from B closes.
  run firedTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A")).then(ServeInstall("B", 1))
      .then(PlaceWatch).then(RecordWatch).then(Restart("B"))
      .expect(s.watch.st == "dropped" and s.links.get(1).srv == "closed")
      .then(OutNotice("A"))
      .expect(s.settling.get("A") == 1 and s.watch.st == "dropped")
      .then(LinksLost("A"))
      .expect(s.watch.st == "fired")
}

// Without session counts, A's Disconnect leaves B a link A closed,
// and the Down for A's new monitor goes on it.
module replayNoCounts {
  import sessions(COUNTS = false, DROP_ENDED = false, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run noCountsLostDownTest =
    init
      .then(Dial("B")).then(ServeHello("A", 1)).then(FinishDial("B")).then(ServeInstall("A", 1))
      .then(Disconnect("A")).then(LinksLost("A"))
      .then(Dial("A")).then(ServeHello("B", 2)).then(ServeInstall("B", 2)).then(FinishDial("A"))
      .expect(s.out.get("B") == 1 and s.links.get(1).srv == "closed")
      .then(PlaceWatch).then(RecordWatch).then(SendDown)
      .expect(DownLost and Stuck and not(NoLostDown))
}

// Without the wait for settling, A's second incarnation's link goes in at B
// while B's teardown of the first is under way, and its nodeDown, which
// matches by peer name, drops the watcher A's new monitor put there.
module replayNoSettling {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = false, FORGET = false, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run settlingDropsWatchTest =
    init
      .then(Dial("A")).then(Restart("A")).then(Dial("A"))
      .then(ServeHello("B", 1)).then(ServeInstall("B", 1)).then(InNotice("B"))
      .then(ServeHello("B", 2)).then(FinishDial("A")).then(PlaceWatch)
      .then(ServeInstall("B", 2)).then(RecordWatch)
      .expect(s.settling.get("B") == 1 and s.watch.st == "recorded")
      .then(LinksLost("B"))
      .expect(s.watch.st == "dropped" and Stuck and not(NoLostDown))
}

// Disconnect forgets the newest incarnation: the held link of
// B's replaced incarnation goes in as a restart and takes its count back,
// and the session Disconnect ended is forgotten.
module replayForgetNewest {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = true, WATCH = true, CALL = false, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run forgetNewestStaleOutTest =
    init
      .then(Dial("B")).then(Restart("B")).then(Dial("B"))
      .then(ServeHello("A", 1)).then(ServeHello("A", 2))
      .then(FinishDial("B")).then(ServeInstall("A", 2))
      .then(Disconnect("A")).then(LinksLost("A"))
      .expect(s.newest.get("A") == 0 and s.epochs.get("A") == 1)
      .then(ServeInstall("A", 1))
      .expect(s.inb.get("A") == 1 and s.epochs.get("A") == 0)
      .then(Dial("A")).then(ServeHello("B", 3)).then(ServeInstall("B", 3))
      .then(FinishDial("A")).then(LinksLost("A")).then(FinishDial("A"))
      .expect(not(NoStaleOut))

  // TLC's shortest trace (17 steps): Disconnect marks A's dial to B's
  // replaced incarnation, whose admit, after the lift, meets it as a restart
  // and takes its count, 0. B keeps a link A closed, and the Down goes on it.
  run forgetNewestDialLostDownTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(Restart("B"))
      .then(Dial("B")).then(ServeHello("A", 2)).then(ServeInstall("A", 2))
      .then(Disconnect("A")).then(LinksLost("A"))
      .then(FinishDial("A"))
      .expect(s.dialing.get("A") == 0 and s.newest.get("A") == 1 and s.epochs.get("A") == 0)
      .then(Dial("A")).then(ServeHello("B", 3)).then(FinishDial("A"))
      .then(PlaceWatch).then(FinishDial("B")).then(ServeInstall("B", 3))
      .then(RecordWatch).then(SendDown)
      .expect(DownLost and Stuck and not(NoLostDown))

  run forgetNewestLostDownTest =
    forgetNewestStaleOutTest
      .then(PlaceWatch).then(RecordWatch).then(SendDown)
      .expect(DownLost and Stuck and not(NoLostDown))
}

// The code as it is, with a call.
module replayCalls {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = false, CALL = true, MSGS = 0, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run answeredTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A")).then(ServeInstall("B", 1))
      .then(CallRemote).then(ReceiveCall)
      .then(Dial("B")).then(ServeHello("A", 2)).then(FinishDial("B")).then(ServeInstall("A", 2))
      .then(Reply).then(DeliverReply)
      .expect(s.call.st == "answered" and Quiet and Safety)

  // A's call is on a link that broke while B held it unread, and A, which
  // still reads B's link, dials again in the same session. B refuses the
  // held link once the new one went in, and since the session is still the
  // one its Hello named, ends it (errUnread): the call fails.
  run unreadEndsSessionTest =
    init
      .then(Dial("B")).then(ServeHello("A", 1)).then(FinishDial("B")).then(ServeInstall("A", 1))
      .then(Dial("A")).then(ServeHello("B", 2)).then(FinishDial("A"))
      .then(CallRemote).then(Break(2)).then(OutNotice("A"))
      .expect(s.out.get("A") == 0 and s.inb.get("A") == 1 and s.settling.get("A") == 0)
      .then(Dial("A")).then(ServeHello("B", 3)).then(FinishDial("A")).then(ServeInstall("B", 3))
      .expect(s.lastInN.get("B") == 2 and s.links.get(2).seq == 1)
      .then(ServeInstall("B", 2))
      .expect(s.inb.get("B") == 0 and s.out.get("B") == 0 and s.settling.get("B") == 1)
      .then(InNotice("A")).then(LinksLost("A"))
      .expect(s.call.st == "failed")
}

// Without lastIn, A's link held at B goes in after A's next one,
// and its older message is dispatched after the newer one.
module replayNoLastIn {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = false, SETTLE = true, FORGET = false, WATCH = false, CALL = false, MSGS = 2, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run lastInMisorderTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A")).then(Send)
      .then(Disconnect("A")).then(LinksLost("A"))
      .then(Dial("A")).then(ServeHello("B", 2)).then(FinishDial("A")).then(Send)
      .then(ServeInstall("B", 2)).then(DeliverMsg)
      .expect(s.gotN == 2 and InOrder)
      .then(ServeInstall("B", 1)).then(LinksLost("B")).then(ServeInstall("B", 1))
      .expect(s.inb.get("B") == 1)
      .then(DeliverMsg)
      .expect(s.misordered and not(InOrder))
}

// The same trace against the code as it is: the held link is refused.
module replayMessages {
  import sessions(COUNTS = true, DROP_ENDED = true, LAST_IN = true, SETTLE = true, FORGET = false, WATCH = false, CALL = false, MSGS = 2, MAX_LINKS = 3, MAX_INC = 2).* from "./sessions"

  run lastInRefusesTest =
    init
      .then(Dial("A")).then(ServeHello("B", 1)).then(FinishDial("A")).then(Send)
      .then(Disconnect("A")).then(LinksLost("A"))
      .then(Dial("A")).then(ServeHello("B", 2)).then(FinishDial("A")).then(Send)
      .then(ServeInstall("B", 2))
      .expect(HeldBehind)
      .then(DeliverMsg)
      .then(ServeInstall("B", 1))
      .expect(s.links.get(1).srv == "closed" and s.inb.get("B") == 2 and s.settling.get("B") == 0 and InOrder)
}
