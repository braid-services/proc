# Invariants

What `proc` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise and which tests fail when it does not:
every test named under **Guards** failed when the invariant was broken on
purpose (the edit is under **Broken on purpose**), and says so in the line
above its func (`// Guards I07.`). **FuzzScenario** names the property its
check enforces, where one does; **Model** names the properties of the formal
model in `spec/` that check it, comma-separated, each marked as a test is,
in the line above it; in a Model item, words in parentheses after a name,
and all after a colon, are prose. `scripts/invariants.sh` fails CI when no
test guards an invariant, a guard names none, two sections share an ID, or
a section's **Guards** or **Model** item differs from the tests or
properties marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The breaks were made on 2026-12-03, I35's to I37's on 2026-12-07, I46's
on 2026-12-11, I47's on 2026-12-13, I48's on 2026-12-15, each edit run with
`go test -race` and undone. "Hung" is a test that ran out `-timeout`, or ended in synctest's
deadlock panic, which stops the package there. Where nothing failed, the
test named was written then, and fails with the edit.

- [I01](#i01-per-sender-order): Per-sender order
- [I02](#i02-a-processs-last-message-comes-before-its-down): A process's last message comes before its Down
- [I03](#i03-nothing-is-dispatched-from-a-closed-link): Nothing is dispatched from a closed link
- [I04](#i04-a-new-session-waits-for-the-old-ones-downs): A new session waits for the old one's Downs
- [I05](#i05-each-change-counted-in-settling-is-settled-once): Each change counted in settling is settled once
- [I06](#i06-inbound-links-go-in-in-the-order-of-their-hellos): Inbound links go in in the order of their Hellos
- [I07](#i07-a-peer-is-declared-down-from-its-inbound-link): A peer is declared down from its inbound link
- [I08](#i08-both-ends-count-the-same-sessions): Both ends count the same sessions
- [I09](#i09-an-older-incarnation-is-fenced-for-good): An older incarnation is fenced for good
- [I10](#i10-a-call-or-watch-is-recorded-once-its-link-is-known): A call or watch is recorded once its link is known
- [I11](#i11-link-events-in-order-and-no-hook-after-stop): Link events in order, and no hook after Stop
- [I12](#i12-dispatch-never-waits-for-a-dial): Dispatch never waits for a dial
- [I13](#i13-an-answer-that-cannot-go-back-cuts-the-link-its-request-came-by): An answer that cannot go back cuts the link its request came by
- [I14](#i14-a-wrong-type-is-a-dead-letter-never-a-panic): A wrong type is a dead letter, never a panic
- [I15](#i15-at-most-once): At most once
- [I16](#i16-answers-are-never-refused-by-a-bound): Answers are never refused by a bound
- [I17](#i17-one-admission-decision-per-link): One admission decision per link
- [I18](#i18-a-peers-bytes-never-panic-or-stall-a-node): A peer's bytes never panic or stall a node
- [I19](#i19-a-local-send-allocates-nothing-and-configuration-fails-in-newnode): A local Send allocates nothing, and configuration fails in NewNode
- [I20](#i20-nothing-is-queued-that-the-peer-would-refuse): Nothing is queued that the peer would refuse
- [I21](#i21-a-monitor-fires-once-when-it-is-due): A monitor fires once, when it is due
- [I22](#i22-nothing-reaches-a-later-incarnations-process): Nothing reaches a later incarnation's process
- [I23](#i23-no-user-code-under-a-lock-and-one-lock-order): No user code under a lock, and one lock order
- [I24](#i24-only-a-processs-goroutine-carries-pprof-labels): Only a process's goroutine carries pprof labels
- [I25](#i25-the-program-is-left-alone-and-stop-waits-for-what-it-started): The program is left alone, and Stop waits for what it started
- [I26](#i26-wait-is-local-only): Wait is local only
- [I27](#i27-a-wire-change-bumps-the-protocol-version): A wire change bumps the protocol version
- [I28](#i28-the-nodes-waitgroups-are-joined-only-while-safe): The node's WaitGroups are joined only while safe
- [I29](#i29-a-spawned-process-runs-even-if-a-hook-panics): A spawned process runs even if a hook panics
- [I30](#i30-a-call-is-answered-once-with-its-own-answer): A call is answered once, with its own answer
- [I31](#i31-a-link-fires-once-when-it-is-due): A link fires once, when it is due
- [I32](#i32-member-hooks-announce-each-change-once): Member hooks announce each change once
- [I33](#i33-a-frame-handed-to-grpc-is-not-changed-after): A frame handed to gRPC is not changed after
- [I34](#i34-a-process-found-exited-has-left-the-registry): A process found exited has left the registry
- [I35](#i35-a-reply-comes-after-what-its-callee-sent-before-it): A reply comes after what its callee sent before it
- [I36](#i36-an-unanswered-call-fails-with-the-sentinel): An unanswered call fails with the sentinel
- [I37](#i37-no-down-is-received-once-demonitored): No Down is received once demonitored
- [I38](#i38-a-watch-that-cannot-go-cuts-the-peers-link): A watch that cannot go cuts the peer's link
- [I39](#i39-a-hook-runs-once-the-snapshots-show-what-it-reports): A hook runs once the snapshots show what it reports
- [I40](#i40-stopped-closes-once-the-first-stop-has-returned-and-not-before): Stopped closes once the first Stop has returned, and not before
- [I41](#i41-the-map-inspect-returns-is-the-callers): The map Inspect returns is the caller's
- [I42](#i42-a-context-names-its-process-and-its-message-its-sender): A context names its process, and its message its sender
- [I43](#i43-wait-is-answered-after-the-processs-other-watchers): Wait is answered after the process's other watchers
- [I44](#i44-a-node-numbers-its-processes-in-spawn-order): A node numbers its processes in spawn order
- [I45](#i45-a-frame-is-dispatched-as-its-dialer-sent-it-whole-or-not-at-all): A frame is dispatched as its dialer sent it, whole or not at all
- [I46](#i46-a-processs-name-and-its-pid-come-and-go-as-one): A process's name and its PID come and go as one
- [I47](#i47-a-snapshot-shows-the-calls-a-process-waits-on): A snapshot shows the calls a process waits on
- [I48](#i48-an-exit-comes-before-queued-mail): An exit comes before queued mail
- [What this map leaves open](#what-this-map-leaves-open)

## I01 Per-sender order

Messages from one sender to one process arrive in the order they were sent,
local or remote.

- **Enforced by:** the mailbox and each link's queue are FIFO (`mailbox`,
  `linkQueue`); one
  outbound link per peer (`getOut`), one writer (`writeLoop`, through
  `outLink.write`) that keeps a batch's order and puts what it did not write
  back in front (`putBack`);
  `inLink.deliver` dispatches a frame's envelopes in order
- **Guards:** TestRemoteOrdering, TestDispatchAnswersKeepTheirOrder,
  TestLinkQueuePutBack, FuzzScenario
- **FuzzScenario:** per-sender order
- **Model:** InOrder (`messages`)
- **Broken on purpose:** `inLink.deliver` dispatched a frame's envelopes
  last first: TestRemoteOrdering, TestDispatchAnswersKeepTheirOrder,
  FuzzScenario. `putBack` put what the writer did not write behind what was
  queued since: TestLinkQueuePutBack.

## I02 A process's last message comes before its Down

A process's last message to a watcher arrives before the watcher's `Down` of
it.

- **Enforced by:** `terminate` runs once the process's function has
  returned, and sends its `Down`s on the queue and link its messages took
  (`down`, `routeOrCut`, `route`), which keep their order (I01)
- **Guards:** TestALastMessageGoesOutBeforeItsDown
- **FuzzScenario:** nothing arrives from a process after a `Down` says it
  ended
- **Broken on purpose:** `writeLoop` moved each `Down` of a batch ahead of
  the messages before it: nothing failed;
  TestALastMessageGoesOutBeforeItsDown was written.

## I03 Nothing is dispatched from a closed link

Nothing from an inbound link is dispatched once it has closed: the
`Down{noconnection}` that follows is never overtaken by a message from that
link.

- **Enforced by:** `inLink.mu`, held by `deliver` while it dispatches a
  frame and by `close`, which sets `stopped` under it
- **Guards:** TestNoDispatchAfterClose
- **Broken on purpose:** `deliver` dispatched after `close`:
  TestNoDispatchAfterClose. (`close` setting `stopped` without the lock
  fails most of the suite under `-race`.)

## I04 A new session waits for the old one's Downs

Nothing a new session carries is dispatched before the old session's
`Down`s, and the old session's end fails no call and fires no watch that
went on the new one.

- **Enforced by:** `settling`, `settled`: `admitIn` waits before an inbound
  link goes in, `admitOut` before a dialed link does
- **Guards:** TestNewSessionWaitsForTheOldOnesDown,
  TestNewStreamsSettleInOrder,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced,
  TestLinkRefusedWhenANewerIncarnationCameMeanwhile,
  TestALateSessionEndSparesTheNextSessionsCall,
  TestALateSessionEndSparesTheNextSessionsMonitor
- **Broken on purpose:** `admitIn` let a link in without waiting for `settling`:
  TestNewSessionWaitsForTheOldOnesDown, TestNewStreamsSettleInOrder,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced,
  TestLinkRefusedWhenANewerIncarnationCameMeanwhile. `admitOut` did not wait:
  TestALateSessionEndSparesTheNextSessions{Call,Monitor},
  TestACallJoiningAStaleDialIsDialedAgain.

## I05 Each change counted in settling is settled once

Every change to a peer's links counted in `settling` is settled once, when
it is carried out, so the peer's next link never waits for ever.

- **Enforced by:** `takeLinks` with `linksLost`, `outLost`, `installIn`
  (`defer n.settle`, even if a hook panics), `settle`
- **Guards:** TestNewStreamsSettleInOrder,
  TestUnroutableReplyOrDownCutsThePeersLink,
  TestDialRefusedWhenANewerIncarnationCameMeanwhile,
  TestEachSettleUndoesOneChange
- **Broken on purpose:** `installIn` without its `settle`:
  TestNewStreamsSettleInOrder. `outLost` without its:
  TestUnroutableReplyOrDownCutsThePeersLink. `linksLost` without its:
  TestDialRefusedWhenANewerIncarnationCameMeanwhile. `settle` undoing every
  change under way, not one (gremlins' survivor): nothing failed;
  TestEachSettleUndoesOneChange was written.

## I06 Inbound links go in in the order of their Hellos

No inbound link goes in after one from the same incarnation whose `Hello`
was numbered later; such a link, unread, ends the session its `Hello` named
if that session is still on.

- **Enforced by:** `lastIn`, `hellos`, `admitIn`
- **Guards:** TestLinkAfterTheNextOne
- **Broken on purpose:** `admitIn` without the `lastIn` check:
  TestLinkAfterTheNextOne.

## I07 A peer is declared down from its inbound link

A peer is declared down from its inbound link: once that link has ended and
what was read from it is dispatched, or when there is none; an outbound
failure alone only drops the outbound link.

- **Enforced by:** `outLost` (down only with no inbound link), `inLost`,
  `peerDown`; `readFrames` waits for its reader, never for the stream's
  context
- **Guards:** TestOutboundLostWhileInboundAlive
- **Broken on purpose:** `outLost` declared the peer down with an inbound
  link up: TestOutboundLostWhileInboundAlive. `readFrames` selecting on its
  stream's context as well: nothing fails, see below.

## I08 Both ends count the same sessions

Both ends count the same ended sessions: each counts one per session it ends
(`takeLinks`, `outLost`); a larger count heard is taken, not added to; a new
incarnation counts from 0 and its count is taken as it comes; a dial
answered with a smaller count than the dialer's own was made in a session
the dialer ended since, and is dropped without backing off; a handshake that
counts more than `MaxUint64/2`, which no node reaches, is refused either
way, so a count taken is counted on without wrapping.

- **Enforced by:** `epochs`, `supersede`, `helloSession` (the `Hello` counts
  `max(ours, theirs)`, ours 0 for a new incarnation), `overtook`
  (`errSessionEnded`), `judgeMember`, `maxSessions` (`dialerOf`,
  `handshake`)
- **Guards:** TestHelloCountsMoreEndedSessions,
  TestHelloFromASessionThatEnded, TestLinkFromAPeerThatEndedItsSession,
  TestACallJoiningAStaleDialIsDialedAgain,
  TestReplyToAnEarlierIncarnationIsDropped,
  TestBothEndsCountTheSameSessions, TestASessionCountNoNodeReachesIsRefused
- **Model:** Agreement, NoStaleOut
- **Broken on purpose:** `supersede` counted one more on a larger count
  instead of taking it: TestHelloCountsMoreEndedSessions,
  TestHelloFromASessionThatEnded,
  TestALateSessionEndSparesTheNextSessionsCall. `overtook` kept a link
  whose `Hello` counted fewer sessions: TestHelloFromASessionThatEnded,
  TestACallJoiningAStaleDialIsDialedAgain. The `Hello` sent this node's
  count, not the larger: TestLinkFromAPeerThatEndedItsSession. `takeLinks`
  counted no ended session: TestACallJoiningAStaleDialIsDialedAgain,
  TestLinkAfterTheNextOne. `outLost` counted none:
  TestHelloFromASessionThatEnded. `helloSession` not counting a new
  incarnation's sessions from 0, the check dropped:
  TestReplyToAnEarlierIncarnationIsDropped; the check negated (gremlins'
  survivor): nothing failed. TestBothEndsCountTheSameSessions was written,
  and fails for both. `judgeMember` keeping the count for an incarnation
  reported newer: nothing fails, see below. `supersede`'s `ended` ignoring a
  restart (go-mutesting's survivor): TestARestartEndsTheOldSessionAsOne,
  which checks the reason the old session ends with. `dialerOf` took the
  dialer's count, or `handshake` the `Hello`'s, however large: nothing
  failed; TestASessionCountNoNodeReachesIsRefused was written, and fails for
  each.

## I09 An older incarnation is fenced for good

A node refuses every link with an incarnation of a peer older than the
newest it has seen, for as long as it runs: nothing lifts the fence, not
`Disconnect`, not Membership reporting the newest gone (`docs/DESIGN.md`,
The fence never lifts); a newer incarnation's links replace the older
one's.

- **Enforced by:** `newest`, `stale`, `meet`, `supersede`, `helloSession`,
  `admitIn`, `admitOut`, `judgeMember`, `recordMember`
- **Guards:** TestOldIncarnationIsRefused,
  TestDialReachingAnOldIncarnationFails,
  TestNewIncarnationDropsTheOldOnesLinks, TestDisconnectKeepsTheFence,
  TestFenceHoldsWhenTheNewestIsGone,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced,
  TestDialRefusedWhenANewerIncarnationCameMeanwhile,
  TestLinkRefusedWhenANewerIncarnationCameMeanwhile
- **Model:** Fenced
- **Broken on purpose:** `stale` refused nothing:
  TestOldIncarnationIsRefused, TestDialReachingAnOldIncarnationFails,
  TestNewIncarnationDropsTheOldOnesLinks,
  TestDialRefusedWhenANewerIncarnationCameMeanwhile,
  TestLinkRefusedWhenANewerIncarnationCameMeanwhile,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced,
  TestFenceHoldsWhenTheNewestIsGone, TestDisconnectKeepsTheFence.
  `Disconnect` forgot `newest`: TestDisconnectKeepsTheFence,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced. `judgeMember` forgot it
  for a member gone: TestFenceHoldsWhenTheNewestIsGone,
  TestAHeldLinkOfAReplacedIncarnationStaysFenced. `meet` recorded no newer
  incarnation: most of the session tests.

## I10 A call or watch is recorded once its link is known

A call to a peer's process, or a watch of one, is recorded only once the
link it goes on is known: the end of a session it never went on neither
fails nor fires it.

- **Enforced by:** `callRemote` (`pending` after `getOut`), `placeWatch`,
  `getOut` dialing again on `errSessionEnded`
- **Guards:** TestALateSessionEndSparesTheNextSessionsCall,
  TestALateSessionEndSparesTheNextSessionsMonitor,
  TestACallJoiningAStaleDialIsDialedAgain
- **Broken on purpose:** `callRemote` put the call in `pending` before
  `getOut`: TestALateSessionEndSparesTheNextSessionsCall,
  TestACallJoiningAStaleDialIsDialedAgain. `getOut` did not dial again on
  `errSessionEnded`: TestACallJoiningAStaleDialIsDialedAgain. `placeWatch`
  recorded before `getOut`: TestALateSessionEndSparesTheNextSessionsMonitor.

## I11 Link events in order, and no hook after Stop

A session's start is announced once, before its end (`OnLinkUp`, then
`OnLinkDown`), whichever end linked first; no hook runs on the node's
goroutines after a `Stop` returns nil, the first or a later one: not a
session's end under way when it began, nor a writer's dead letters. A
`Stop` returns once its ctx is done, even while a hook holds a link it
closes, and leaves nothing of its own waiting behind it.

- **Enforced by:** `began`, `announcing`, `linkUp`, `linkDown`; the first
  `Stop` begins its work on a goroutine of its own (`tearDown`), which
  closes the links, and every `Stop` waits, until its own ctx is done, for
  the same channels: `gone` (`n.wg`), `quiet` (`announcing`; `settling`,
  every teardown, `Disconnect`'s included, until its hooks ran; `closing`,
  every outbound link dropped, until its writer is quiet, `closed`; and the
  writers of the links it closed), `dialed` (`n.dialWG`, waited for once
  the calls failed) and the Membership's watch (`watched`); `tearDown`'s
  waits end early only once the first `Stop` has given up (`gaveUp`), which
  then returns once the links are taken (`taken`); a
  `Stop` while the first runs (`halted`) returns `ErrNodeStopped` at once,
  never nil; `Start` drains a watch it gave up, which Stop does not wait
  for, running no hook
- **Guards:** TestLinkDownFollowsItsLinkUp,
  TestStopWaitsForTheMembershipWatch,
  TestStopWaitsForAnInboundLinkAnnouncing,
  TestLinkUpOnceWhenThePeerLinksFirst, TestStartFindsStopBeganWhileWatching,
  TestStopWaitsForASessionEndUnderWay,
  TestStopWaitsForALostLinksDeadLetters,
  TestStopWaitsForAWritersDeadLetters,
  TestAStopAfterAnotherWaitsForWhatItLeft,
  TestStopLeavesWithItsContextWhileAHookHoldsALink,
  TestStopLeavesALinksCloseToItsContext, TestStopsCutShortShareTheirWaits,
  TestStopLeavesATeardownsQueuedCallUnsent
- **Broken on purpose:** `linkDown` did not wait for `announcing`:
  TestLinkDownFollowsItsLinkUp. `Stop` did not wait for the Membership's
  watch: TestStopWaitsForTheMembershipWatch. `Stop` did not wait for
  `announcing`: nothing failed (a dial's announcing is waited on through
  `n.dialWG`); TestStopWaitsForAnInboundLinkAnnouncing was written.
  `putOut` announced a link-up with an inbound link already in: nothing
  failed; TestLinkUpOnceWhenThePeerLinksFirst was written. `Start` read a
  watch that Stop, begun meanwhile, did not wait for, as floatdrop/grpcproc
  v0.17.0's did: its member hooks ran after Stop returned;
  TestStartFindsStopBeganWhileWatching was made to check it, and fails.
  `Stop` did not wait for `settling`: an inbound link's end ran
  `OnLinkDown` after Stop returned nil;
  TestStopWaitsForASessionEndUnderWay was written. `outLost` did not count
  in `closing` an outbound link lost with the inbound one up:
  TestStopWaitsForALostLinksDeadLetters. `finish` or `closed` did
  not wait for the writer (`outLink.quiet`), or a later `Stop` for the
  writers of the links the first closed: the
  TestStopWaitsForAWritersDeadLetters case for each. A second `Stop`
  returned nil at once: TestAStopAfterAnotherWaitsForWhatItLeft. `Stop`
  closed the links itself, as it did until 2026-12-04, and waited for a
  hook that held one past its ctx: nothing failed;
  TestStopLeavesWithItsContextWhileAHookHoldsALink (an inbound link's
  dispatch in `OnDeadLetter`) and TestStopLeavesALinksCloseToItsContext
  (an outbound link's close in it) were written. Each `Stop` waited for the
  processes on a goroutine of its own, as it did until then: nothing failed;
  TestStopsCutShortShareTheirWaits was written.

## I12 Dispatch never waits for a dial

Dispatch never waits for a dial: an answer it makes to a peer it has no link
to yet is queued on the dial and written first once the link is up.

- **Enforced by:** `routeOrCut` (`dispatching`), `dialOp.answers`
- **Guards:** TestFailedDialCutsOnlyTheLinksItAnswers,
  TestDispatchAnswersDoNotWaitForADial
- **Broken on purpose:** `routeOrCut` routed dispatch's answers as any
  other, waiting for the dial: TestFailedDialCutsOnlyTheLinksItAnswers;
  TestDispatchAnswersDoNotWaitForADial hung.

## I13 An answer that cannot go back cuts the link its request came by

A reply or a `Down` that cannot be routed cuts the inbound link its request
came by, so the peer's calls fail and its monitors fire; never a link of a
newer session.

- **Enforced by:** `answerTo.via`, `watcher.via`, `routeOrCut`, `dialOp.cut`
  in `finishDial`
- **Guards:** TestAnAnswerCutsOnlyTheLinkItsCallCameBy,
  TestADownCutsOnlyTheLinkItsWatchCameBy,
  TestADispatchedAnswerCutsOnlyTheLinkItCameBy,
  TestUnroutableReplyOrDownCutsThePeersLink
- **Broken on purpose:** `routeOrCut` cut the peer's current inbound link,
  not `via`: TestAnAnswerCutsOnlyTheLinkItsCallCameBy,
  TestADownCutsOnlyTheLinkItsWatchCameBy. It cut nothing:
  TestUnroutableReplyOrDownCutsThePeersLink,
  TestADownCutsOnlyTheLinkItsWatchCameBy. `finishDial` cut nothing for the
  answers it could not write: TestADispatchedAnswerCutsOnlyTheLinkItCameBy,
  TestUnroutableReplyOrDownCutsThePeersLink.

## I14 A wrong type is a dead letter, never a panic

A message of a type the process does not take is a dead letter with reason
`type`, and a call of one fails with `ErrType`: never a panic in the
process. `Accepts` reports the same type check through any view of the
process, including `Self`.

- **Enforced by:** `deliver` calls `Accepts`, which uses the type check
  fixed at spawn; `decodeBody` in `dispatchSend`, `dispatchCall` and
  `dispatchReply`
- **Guards:** TestAContextCarriesItsProcessAndSender, TestTypeMismatchIsDeadLetter
- **Broken on purpose:** `deliver` skipped `accept`:
  TestTypeMismatchIsDeadLetter.

## I15 At most once

Each message and call is delivered at most once; only a `LinkError` whose
`Unsent` is set says it never left and is safe to send again.

- **Enforced by:** the link's queue hands each envelope to one write;
  `outLink.write` puts back only what it did not write; `lost` marks only those
  `Unsent`
- **Guards:** TestLostEnvelopes, TestOutboundWriteFailure
- **FuzzScenario:** at most once
- **Broken on purpose:** `lost` failed written calls as `Unsent`:
  TestOutboundWriteFailure. `outLink.write` put the written frame back too:
  TestOutboundWriteFailure. `linkQueue.close` kept what it returned, for
  the writer to send what `lost` called `Unsent`: nothing failed, and
  TestLostEnvelopes, made to look, fails.

## I16 Answers are never refused by a bound

Replies, `Down`s, `Exited`s, monitors and exits are never refused by
`MaxQueued`, `MaxQueuedBytes` or a mailbox's limit.

- **Enforced by:** `outLink.send` bounds only sends and calls; a mailbox's
  limit refuses only messages and calls (`offer`, `queueCall`), never what
  `push` queues
- **Guards:** TestLinkBound, TestMailboxLimit,
  TestAnExitedGetsPastAFullMailbox
- **Broken on purpose:** `outLink.send` bounded every kind: TestLinkBound.
  `deliverDown` queued a `Down` within the mailbox's limit:
  TestMailboxLimit. `exitSignal` queued an `Exited` within it: nothing
  failed; TestAnExitedGetsPastAFullMailbox was written.

## I17 One admission decision per link

Admission is one decision per link: `Admit` refuses the link or returns the
`Policy` for it; what the `Policy` refuses is answered as for a process that
does not exist; answers (replies, `Down`s, demonitors) are never judged,
and count only from the peer they answer.

- **Enforced by:** `serveLink` (`admit`, which refuses every peer for an
  unset `Admit`), `dispatch` (`opOf`, `admits`);
  `deliverReply`, `dropWatch` (an answer from the peer asked)
- **Guards:** TestPolicyLetsAnswersThrough, TestAdmitRefuses, TestAdmitByCertificate,
  TestPolicySeesOps, TestAPolicyJudgesByName,
  TestWhatAPolicyRefusesIsNoProcess, TestAnAnswerCountsOnlyFromItsPeer,
  TestNoAdmitRefusesEveryPeer
- **Broken on purpose:** `opOf` judged replies, `Down`s and demonitors:
  TestPolicyLetsAnswersThrough. `serveLink` ignored `Admit`'s error:
  TestAdmitRefuses, TestAdmitByCertificate (the `Admit` of `Config`'s
  mutual-TLS example). `serveLink` called an unset `Admit`: a panic in
  TestNoAdmitRefusesEveryPeer. `dispatch` ignored the `Policy`:
  TestPolicySeesOps, TestAPolicyJudgesByName. A refused call, or monitor,
  went unanswered: TestAPolicyJudgesByName only;
  TestWhatAPolicyRefusesIsNoProcess was written. `dispatch` took a reply,
  and `dropWatch` a `Down`, from whichever peer sent it:
  TestAnAnswerCountsOnlyFromItsPeer was written.

## I18 A peer's bytes never panic or stall a node

No bytes a peer sends make a node panic or stall, nor does a link keep the
names of body types without end.

- **Enforced by:** `dispatch`, `serveLink` (`dialerOf`), `handshake`, the generated
  getters; `frameIn.addType` (`maxTypeBytes`)
- **Guards:** FuzzDispatch, FuzzServeLink,
  TestALinkKeepsTheBodyTypesItsFramesName
- **Broken on purpose:** `dispatch` cut an exit's reason to its first byte,
  which panics on an empty one: FuzzDispatch, FuzzServeLink, each run alone
  (TestMonitorReasons and TestGlobal hit it first in a full run). `addType`
  with no bound: TestALinkKeepsTheBodyTypesItsFramesName.

## I19 A local Send allocates nothing, and configuration fails in NewNode

A local `Send` allocates nothing and never panics; a configuration error is
`NewNode`'s, never later.

- **Enforced by:** the send path passes `dest` and `item` by value, and the
  mailbox reuses its buffers (`mailbox`); `NewNode` validates
- **Guards:** TestNewNodeValidation, TestALocalSendAllocatesNothing,
  TestANodeNameIsPrintableASCII
- **Broken on purpose:** a debug log of the target on every send, which
  allocates: nothing failed; TestALocalSendAllocatesNothing was written,
  which counts every allocation of the program over a round of sends.
  `NewNode` took a MaxMessageSize under 64 KiB: TestNewNodeValidation. It
  took a name gRPC metadata cannot carry, which failed only at the first
  dial: TestANodeNameIsPrintableASCII was written. It took a node with a
  `Resolver` and no `Admit`, whose calls to peers then waited out their
  deadlines for replies it refused: TestNewNodeValidation. It took a node
  with an `Admit` and no `Resolver`, whose replies to the peers it let in
  had no route, and cut their links: TestNewNodeValidation.

## I20 Nothing is queued that the peer would refuse

Nothing is queued on a link that its peer would refuse: a send or call that
cannot travel fails (`ErrTooLarge`, invalid UTF-8), an answer is made to
fit, a message to a name that cannot travel is not sent and reaches no
process; a node name is printable ASCII with no space at either end, as gRPC
metadata carries it: `NewNode` refuses another, a peer whose name is not gets
no link, and a member whose name is not, or whose text cannot travel, is not
listed. A new string or unbounded field on an envelope goes through one of
these.

- **Enforced by:** `encode`, `fits`, `replyEnv`, `wireText`, `wireName` with
  `outLink.reaches`, `validNode` (`NewNode`, `getOut`, `dialerOf`,
  `recordMember`)
- **Guards:** TestMaxMessageSize, TestUnsendableIsRefusedAndTheLinkStays,
  TestUnsendableReplyIsAnError, TestNamesAndReasonsTravelAsText,
  TestPeerTextThatCannotTravel, TestMembers, TestANodeNameIsPrintableASCII
- **Broken on purpose:** `fits` let anything through: TestMaxMessageSize,
  TestUnsendableIsRefusedAndTheLinkStays, TestUnsendableReplyIsAnError.
  `wireText` cut nothing: TestNamesAndReasonsTravelAsText. `wireName` sent a
  name that cannot travel: TestNamesAndReasonsTravelAsText. `getOut` dialed
  a name that cannot travel: TestPeerTextThatCannotTravel; `dialerOf` took
  one: TestPeerTextThatCannotTravel. `recordMember` listed any member:
  TestMembers, TestMemberHooks. `encode` took metadata that is not UTF-8:
  TestUnsendableIsRefusedAndTheLinkStays. Node names were held to valid
  UTF-8 only: a node named `café` started, and every dial it made failed
  on gRPC's check of its metadata; TestANodeNameIsPrintableASCII was
  written.

## I21 A monitor fires once, when it is due

A monitor fires at most once, and exactly once for a target that ended, does
not exist, or cannot be reached.

- **Enforced by:** `dropWatch` takes the monitor as it fires, for a `Down`
  from its target's node only; `terminate`
  sends each watcher its `Down`; `deliverMonitor` answers noproc;
  `nodeDown`/`proc.peerDown` fire noconnection
- **Guards:** TestSpawnMonitorSeesInstantExit, TestMonitorReasons,
  TestReplacedLinkDownsFirst, TestLinkToNothing, FuzzScenario,
  TestAnAnswerCountsOnlyFromItsPeer
- **FuzzScenario:** a monitor fires at most once, for its target, and
  exactly once for a target that ended
- **Model:** NoLostDown (`watches`): never lost while the session stays up;
  not "at most once"
- **Broken on purpose:** `dropWatch` left the monitor in place:
  TestSpawnMonitorSeesInstantExit, TestSpawnLinks. `terminate` sent no
  `Down` to a peer's watchers: TestMonitorReasons, FuzzScenario and a
  dozen more; none to this node's: TestExitReportedBeforeItsConsequences.
  `nodeDown` fired no monitor: TestReplacedLinkDownsFirst,
  TestMonitorReasons, TestKillAndRestart and more. `deliverMonitor`
  answered no noproc: TestMonitorReasons, TestLinkToNothing, FuzzScenario.
  `dropWatch` ended a monitor on a `Down` from any peer:
  TestAnAnswerCountsOnlyFromItsPeer was written.

## I22 Nothing reaches a later incarnation's process

Nothing addressed to a process of an earlier incarnation of a node reaches a
process of a later one.

- **Enforced by:** `outLink.reaches`: an envelope does not say which
  incarnation its target is of, so none goes on a link that reaches another;
  `lookup`, for a PID of this node
- **Guards:** TestMonitorReasons, TestKillAndRestart,
  TestALinkCarriesNothingForAnotherIncarnation,
  TestAnAnswerQueuedOnADialGoesToItsIncarnationAlone,
  TestAPIDOfThisNodesEarlierStartReachesNoProcess
- **FuzzScenario:** never to a process of a node that restarted since
- **Broken on purpose:** `reaches` let what is for an earlier incarnation go:
  TestMonitorReasons (stale incarnation), TestKillAndRestart,
  TestReplyToAnEarlierIncarnationIsDropped,
  TestALinkCarriesNothingForAnotherIncarnation,
  TestAnAnswerQueuedOnADialGoesToItsIncarnationAlone. It took one of a later
  incarnation for gone: TestALinkCarriesNothingForAnotherIncarnation.
  `lookup` took a PID of any incarnation:
  TestAPIDOfThisNodesEarlierStartReachesNoProcess.

## I23 No user code under a lock, and one lock order

No user code or hook runs under `n.mu` or a process's `mu`,
the `mu` of an exiting process included. Locks go in one order: an inbound
link's `mu`, `n.mu`, a process's `mu` (one at a time); `pendingMu` and
`waitersMu` are leaves.

- **Enforced by:** `spawn`, `terminate`, `took`, `deadLetter`, `linkUp`,
  `linkDown`, `memberChanged` call hooks with no lock held; `supersede` lets
  go of `n.mu` around `linksLost`; a failed dial's error, the Resolver's or
  an interceptor's, is formatted outside `n.mu` (`finishDial`), and a send
  that `dialFor` fails meanwhile is told its text (`dialFailed`)
- **Guards:** TestHooksRunWithNothingLocked,
  TestABackedOffSendFormatsNoErrorUnderALock
- **Broken on purpose:** `OnSpawn` under `n.mu`:
  TestAProcessRunsWhenItsSpawnHookPanics hung. `OnLinkUp` under `n.mu`:
  TestLinkUpPanicSettles hung. `OnDeadLetter` under `n.mu` shared:
  TestDialRefusedWhenANewerIncarnationCameMeanwhile hung. `OnReceive` under
  the process's `mu`: nothing failed. `OnExit` under the exiting process's
  `mu`, which `Processes` no longer lists: nothing failed.
  TestHooksRunWithNothingLocked was written, and fails for all five.
  `dialFor` wrapped the failed dial's error with `%w`, which formats it,
  under `n.mu`: nothing failed; TestABackedOffSendFormatsNoErrorUnderALock
  was written.

## I24 Only a process's goroutine carries pprof labels

A process's goroutine carries its pprof labels; every other goroutine the
package starts carries none.

- **Enforced by:** `profileLabels`, `run` (`SetGoroutineLabels`),
  `unlabelled` on every other `go` and `context.AfterFunc`
- **Guards:** TestProfileLabels, TestADialCarriesNoLabels
- **Broken on purpose:** a process's goroutine without its labels:
  TestProfileLabels. A dial started without `unlabelled`: nothing failed;
  TestADialCarriesNoLabels was written. The writer started without
  `unlabelled`: nothing fails, and nothing can, see below.

## I25 The program is left alone, and Stop waits for what it started

The package opens no listener, reads no environment and sets nothing of the
program's. `Stop` waits, until its ctx is done, for the goroutines it
counts: processes, dials and the Membership's watch, through the channels
that goroutines the first `Stop` starts close last (`gone`, `quiet`,
`dialed`) and the one the watch closes as it ends (`watched`); the one that
closes the links (`tearDown`) starts `quiet`'s and `dialed`'s once it has,
and ends after it starts `dialed`'s. A hook that never returns
keeps them, as it keeps the goroutine it runs on. It closes every link,
whose goroutines end with their stream, uncounted: an outbound link's writer
and reader once `Stop` has flushed and closed it, an inbound link's reader
once its handler returns to the gRPC server the application owns. The wait
for a dropped link's writer (`closed`) is counted in `closing`, which
`Stop` waits for. A
Membership's watch that `Start` gave up is drained, uncounted, until the
Membership closes it.

- **Enforced by:** `n.wg`, `n.dialWG`, `watched`, `Stop`, `tearDown`, `outLink.finish`,
  `inLink.close`; no `init`, no process-wide setter, no package-level
  variable made by more than a value
- **Guards:** TestGracefulStopSendsShutdown, TestStopWaitsForDials,
  TestThePackageLeavesTheProgramAlone, TestStartBoundsTheWatch,
  TestStartFindsStopBeganWhileWatching
- **FuzzScenario:** nothing is left running when the cluster stops
- **Broken on purpose:** `Stop` did not wait for its processes:
  TestGracefulStopSendsShutdown, TestLinkAcrossNodesByNameAndToNothing. It
  did not wait for dials: TestStopWaitsForDials. `Name` read `PROC_DEBUG`
  from the environment, or expanded `$PROC` in a string: nothing failed;
  TestThePackageLeavesTheProgramAlone was written, and fails too for a
  package-level variable made by `strings.ToUpper`. `Start` left a watch it
  gave up unread, as floatdrop/grpcproc v0.17.0's did, when its ctx ended
  during `Watch`: a Membership that sent on it blocked for good;
  TestStartBoundsTheWatch and TestStartFindsStopBeganWhileWatching were made
  to check it, and end in synctest's deadlock panic.

## I26 Wait is local only

`Wait` is local only: it watches a process of this node, and a `Down` a peer
sends to the node's own PID answers no waiter.

- **Enforced by:** `Wait`, `deliverDown` (`waiters`)
- **Guards:** TestWait, TestWaitIgnoresAPeersDown
- **Broken on purpose:** `Wait` took a peer's PID: TestWait. A peer's `Down`
  to the node's PID answered a waiter: TestWaitIgnoresAPeersDown.

## I27 A wire change bumps the protocol version

A change to the wire, `proc.proto` or the handshake's metadata keys
(`link.go`'s `md` constants), bumps `protoVersion`, and the release notes
say whether nodes of the last release and this one can share a cluster.

- **Enforced by:** `protoVersion`, which `dialerOf` checks of each dialer;
  the hash of each version's wire in `wireHashes`
- **Guards:** TestTheWireChangesWithItsVersion
- **Broken on purpose:** the handshake's session key renamed, with
  `protoVersion` as it was: nothing failed; TestTheWireChangesWithItsVersion
  was written, and fails too for a metadata key added.

## I28 The node's WaitGroups are joined only while safe

A goroutine joins one of the node's WaitGroups only before `Stop` waits on
it, or while it counts above zero.

- **Enforced by:** `admitChild` adds to `n.wg` under `n.mu`, never once stopping;
  `dialFor` adds to `n.dialWG` under `n.mu`, never once stopped
- **Guards:** TestNewNodeValidation, TestLostStaleAndSendClosed,
  TestGetOutLooksAgainBeforeDialing
- **Broken on purpose:** `admitChild` took a process once stopping:
  TestNewNodeValidation, and proctest's TestNewNodeRefused and
  TestStartFailed. `outTo` handed out links and dials once stopped:
  TestLostStaleAndSendClosed, TestGetOutLooksAgainBeforeDialing,
  TestNewNodeValidation.

## I29 A spawned process runs even if a hook panics

A process runs once it is spawned, even if a hook panics.

- **Enforced by:** `spawn` starts the goroutine in a call deferred before
  `OnSpawn`
- **Guards:** TestAProcessRunsWhenItsSpawnHookPanics
- **Broken on purpose:** `spawn` started the goroutine after the hooks, not
  deferred: TestAProcessRunsWhenItsSpawnHookPanics.

## I30 A call is answered once, with its own answer

A call is answered once, with the answer to its own request or an error.

- **Enforced by:** a call's ref keys `pending` (`takePending`; a reply
  takes only a call that went to its peer, `deliverReply`) and the
  callee's open calls (taken once by `Reply`, `terminate`,
  `failLocalCalls`; a `Reply` that finds its call taken answers nothing);
  `answer` never blocks; a reply to an earlier incarnation's call does not
  go out (`outLink.reaches`)
- **Guards:** TestReplyToAnEarlierIncarnationIsDropped,
  TestDispatchMalformed, TestLostEnvelopes, TestSecondLocalAnswerIsDropped,
  TestRemoteByPIDAndName, TestASecondReplyIsDropped,
  TestAnAnswerCountsOnlyFromItsPeer, TestAReplyThatPanicsFailsTheCall,
  TestAReplyAfterTheExitIsDropped, TestACallThatStopFailsIsTaken
- **FuzzScenario:** a call returns the answer to its own request, or an
  error
- **Model:** NoLostCall (`calls`): never lost while the session stays up;
  not "once" or "its own"
- **Broken on purpose:** `dispatchReply` took a reply to an earlier incarnation's
  call: TestReplyToAnEarlierIncarnationIsDropped, TestDispatchMalformed.
  `takePending` left the call pending, for a second answer:
  TestLostEnvelopes. `outcome` dropped a handler's error:
  TestRemoteByPIDAndName, TestUnsendableReplyIsAnError and more. `answer`
  blocked on a second answer: TestSecondLocalAnswerIsDropped. `Reply`
  answered a call it found taken: a peer's caller got the second of two
  Replies when the first, which took the call, was slower to send;
  TestASecondReplyIsDropped was written. `dispatch` took a reply from any
  peer: TestAnAnswerCountsOnlyFromItsPeer was written. `Reply` taking a call
  but sending nothing on panic: TestAReplyThatPanicsFailsTheCall timed out
  waiting for the answer. `terminate` left the calls it answered open, and
  `failCalls` those it failed pending, each for a second answer: nothing
  failed; TestAReplyAfterTheExitIsDropped and TestACallThatStopFailsIsTaken
  were written.

## I31 A link fires once, when it is due

A link fires at most once, and exactly once for a target that ended, does
not exist, or cannot be reached: it ends the linker, or gives one that traps
exits one `Exited`. Once an `Unlink` has returned, the link it took back
is gone from its target too, from whichever goroutine either was called.

- **Enforced by:** `dropWatch`, `deliverDown`, `exitSignal`,
  `nodeDown`/`proc.peerDown`; `placeWatch` takes a watch back from its
  target again (`unmonitor`, over the link it went on) when its process no
  longer holds it once it is placed (`holds`), and places none for a process
  that exited while it waited for a dial (`p.exited`)
- **Guards:** TestLinkEndsTheLinker, TestTrapExit, TestSpawnLinks,
  TestLinkAcrossNodes, TestGlobalWatchesNameTheGlobalOnNoConnection,
  FuzzScenario, TestALinkThatFiredCanBePlacedAgain,
  TestAnAnswerCountsOnlyFromItsPeer,
  TestLinkAndUnlinkFromManyGoroutinesLeaveNoWatcher,
  TestLinkAndUnlinkAcrossNodesFromManyGoroutinesLeaveNoWatcher,
  TestALinkWhoseProcessExitedDuringTheDialPlacesNothing
- **FuzzScenario:** a link to a target that ended ends a process that does
  not trap exits, and gives one that does exactly one `Exited`
- **Broken on purpose:** `deliverDown` neither ended a linker nor gave it an
  `Exited`: TestLinkEndsTheLinker, TestTrapExit, TestSpawnLinks,
  FuzzScenario and a dozen more. `nodeDown` ended no linker:
  TestLinkAcrossNodes, TestGlobalWatchesNameTheGlobalOnNoConnection.
  `proc.peerDown` left a link that fired in place, so that linking the
  target again placed nothing: nothing failed;
  TestALinkThatFiredCanBePlacedAgain was written. `dropWatch` ended a link
  on a `Down` from any peer: TestAnAnswerCountsOnlyFromItsPeer.
  `placeWatch` took a watch back again only when its process had exited,
  as it did until 2026-12-04, so an `Unlink` from another goroutine that
  came between the record and the target left a watcher there: nothing
  failed; TestLinkAndUnlinkFromManyGoroutinesLeaveNoWatcher and
  TestLinkAndUnlinkAcrossNodesFromManyGoroutinesLeaveNoWatcher were
  written, and fail under `-race` or on more than one CPU.

## I32 Member hooks announce each change once

Member hooks announce each change to `Members` once, after `Members` shows
it; an event that changes nothing announces nothing.

- **Enforced by:** `recordMember`, `watchMembers`, `memberChanged`
- **Guards:** TestMemberHooks
- **Broken on purpose:** `recordMember` reported a member reported again as
  it was as a change: TestMemberHooks.

## I33 A frame handed to gRPC is not changed after

A frame the writer hands gRPC, and the envelopes it holds, stay as they
were written: gRPC may read a message after `Send` returns. An envelope's
metadata is its own, not a map the application may change once `Send` or
`Call` has returned.

- **Enforced by:** `frameEncoder.frame` gives each frame lists of envelopes
  and of body types of its own, which no buffer of the queue shares; `send`
  and `callRemote` copy the metadata into the envelope before they check it
- **Guards:** TestAWrittenFrameKeepsItsEnvelopes,
  TestALinkNamesABodyTypeOnce, TestAWrittenFrameKeepsItsMetadata
- **Broken on purpose:** The encoder reusing the last frame's list of
  envelopes: TestAWrittenFrameKeepsItsEnvelopes. `fit` writing over
  the last frame's body types: TestALinkNamesABodyTypeOnce. `send`
  and `callRemote` put the caller's map in the envelope, as they did until
  2026-12-04: nothing failed; TestAWrittenFrameKeepsItsMetadata was
  written, and its send, call and OnSend cases fail.

## I34 A process found exited has left the registry

A process that is found to have exited is out of the registry: once `Wait`
returns its reason or `ErrNoProc`, or a watch placed as it exits is
`Down{noproc}`, `Node.Process` does not find it and its name is free, so a
spawn may take the name at once.

- **Enforced by:** `terminate` sets `exited` and deletes the process from
  `procs` and `names` in one critical section, `n.mu` with its `mu` inside;
  what reads them without a lock sees a delete made before it, which the
  table of `procs` it loads, or the `sync.Map` of `names`, holds no more,
  and reads again under `n.mu` what it missed (`procTable.load`,
  `registry.load`, I46)
- **Guards:** TestAProcessFoundExitedHasLeftTheRegistry
- **Broken on purpose:** `terminate` deleted the process under `n.mu`
  after setting `exited` under its `mu`, as it did until 2026-12-05:
  nothing failed; TestAProcessFoundExitedHasLeftTheRegistry was written,
  and fails in 10 runs of 10 on 2, 4 and 8 CPUs, never on 1; its
  monitor half alone fails in 8 of 10 on 2 CPUs, and 10 of 10 on 4 and 8.

## I35 A reply comes after what its callee sent before it

A call returns once every message its callee sent the caller before
answering is in the caller's mailbox, in the order sent, the callee on the
caller's node or another.

- **Enforced by:** a send to a process of this node is in its mailbox when
  `send` returns (`deliver`), and an answer to a caller of this node goes
  on its channel after (`reply`). To a peer's caller, the reply is queued
  on the outbound link the callee's sends took (`routeOrCut`, `route`),
  which keeps their order (I01), and `inLink.deliver` dispatches a frame's
  envelopes in order, the sends into the mailbox before the reply wakes
  the caller (`dispatchReply`)
- **Guards:** TestAReplyComesAfterWhatItsCalleeSentBefore
- **Broken on purpose:** `send` delivered to a process of this node on a
  goroutine of its own: TestAReplyComesAfterWhatItsCalleeSentBefore, in
  10 runs of 10 on 1 and 4 CPUs. `writeLoop` moved each reply of a batch
  ahead of the messages before it: TestAReplyComesAfterWhatItsCalleeSentBefore,
  in 10 runs of 10 on 1 CPU, 7 on 2, 3 on 4 and 1 on 8.

## I36 An unanswered call fails with the sentinel

A call no handler answered fails with the sentinel itself, never a
`*RemoteError`: `ErrNoProc` when its callee does not exist, exits first or
a `Policy` refuses it, `ErrType`, `ErrMailboxFull`. An error a handler
answers with is a `*RemoteError`, which `errors.Is` matches with a
sentinel of the same text: so a caller tells a callee that is gone from
one that answered for another with `errors.AsType`.

- **Enforced by:** `Reply` sends a handler's error as `STATUS_ERROR` with
  its text; what no handler answers goes out with a status of its own
  (`terminate`, `refuseCall`, `undelivered`), and `outcome` turns each
  status but `STATUS_ERROR` into its sentinel
- **Guards:** TestAnUnansweredCallFailsWithTheSentinel,
  TestAReplyThatPanicsFailsTheCall
- **Broken on purpose:** `outcome` turned `STATUS_NOPROC` into a
  `RemoteError` with `ErrNoProc`'s text:
  TestAnUnansweredCallFailsWithTheSentinel. `outcome` turned
  `STATUS_TYPE` and `STATUS_MAILBOX_FULL` into a `RemoteError` with their
  sentinel's text: TestAnUnansweredCallFailsWithTheSentinel. `Reply` sent a
  handler's `ErrNoProc` as `STATUS_NOPROC`:
  TestAnUnansweredCallFailsWithTheSentinel. No `STATUS_NOPROC` on a panic in
  `Reply`: TestAReplyThatPanicsFailsTheCall (I30).

## I37 No Down is received once demonitored

Once `Demonitor` returns, no `Down` of its monitor is received, not even
one already in the mailbox: so a process that monitors before it calls,
and gives up, leaves nothing behind.

- **Enforced by:** a monitor that fires is recorded as due as it is taken
  (`dropWatch`, `proc.peerDown`: `due`); `Demonitor` takes it back, and
  `next` passes over a `Down` no longer due (`takeDue`)
- **Guards:** TestDemonitorTakesBackADownAlreadyQueued
- **Broken on purpose:** `Demonitor` left the `Down` due:
  TestDemonitorTakesBackADownAlreadyQueued. `dropWatch` did not record it
  due: TestDemonitorTakesBackADownAlreadyQueued, which receives none of
  this node's `Down`s. `proc.peerDown` did not:
  TestDemonitorTakesBackADownAlreadyQueued, which receives no
  `noconnection`.

## I38 A watch that cannot go cuts the peer's link

A monitor or a link of a peer's process that gets no link to the peer (its
dial failed, was backed off, or was overtaken by its session's end) fires
at once with `noconnection` and cuts the peer's link to this node current
then, so the peer sees this node as unreachable too and its watches of this
node's processes fire: `noconnection` always comes with the end, at both
ends, of the session current then. That link is the session the watch would
have gone on, even one that came in during the dial, as a watch that waits
out a session's end goes on the next. A watch whose link closes under it
needs no cut: the peer sees that link end, and declares this node down
(I07).

- **Enforced by:** `placeWatch`: on `getOut`'s `LinkError`, the peer's
  `in`, read then, aborted
- **Guards:** TestAWatchThatCannotGoCutsThePeersLink,
  TestAWatchCutsTheLinkCurrentAsItsDialFails
- **Broken on purpose:** `placeWatch` cut nothing:
  TestAWatchThatCannotGoCutsThePeersLink,
  TestAWatchCutsTheLinkCurrentAsItsDialFails; braid.services/pubsub's
  FuzzTopics, whose topic dropped a relay it could not reach while the
  relay's monitor of the topic never fired. It cut the link current as the
  watch was asked for, read before the dial:
  TestAWatchCutsTheLinkCurrentAsItsDialFails.

## I39 A hook runs once the snapshots show what it reports

`OnSpawn` runs once `Processes` and `Process` list the process, `OnExit`
once they no longer do, `OnLinkUp` once `Info` has listed a link of the
session, `OnLinkDown` once it lists none of the session's links, and
`OnMemberUp` and `OnMemberDown` once `Members` reflects the event. So a
snapshot taken after a hook began shows the change it reports, or a later
one: an observer that numbers what the hooks report, then reads the
number before a snapshot, misses nothing by following on from that
number. braid.services/inspect's events are such an observer.

- **Enforced by:** `spawn`: `OnSpawn` after `admitChild` registered the
  process; `terminate`: `OnExit` after the process left `n.procs`; the
  dial and `serveLink`: `linkUp` after the link was put in; `takeLinks`
  before `linksLost`, whose `peerDown` runs `linkDown`; `watchMembers`:
  `memberChanged` after `recordMember`
- **Guards:** TestHooksRunOnceSnapshotsShowTheChange
- **Broken on purpose:** `OnExit` run in `terminate` before the process
  left the registry; `OnMemberUp` run before `recordMember`: each failed
  TestHooksRunOnceSnapshotsShowTheChange.

## I40 Stopped closes once the first Stop has returned, and not before

`Node.Stopped` stays open until the first `Stop` returns, while it waits
for a process too, and is closed from then on, whether that `Stop`
returned nil or its ctx cut it short. After one that returned nil, no
hook runs (I11): what follows the node's events has had the last.

- **Enforced by:** `Stopped` returns `stop.halted`, which the first `Stop`
  closes as it returns, in a `defer`
- **Guards:** TestStoppedClosesOnceStopReturns
- **Broken on purpose:** `Stopped` a channel never closed; the node's
  context's `Done`, closed as `Stop` begins: each failed
  TestStoppedClosesOnceStopReturns.

## I41 The map Inspect returns is the caller's

`Node.Inspect` returns a copy of the map the process's `WithInspect`
function returns, made on the process's goroutine, so the process may go
on changing its own.

- **Enforced by:** `serveInspect` clones the function's map before it
  hands it over
- **Guards:** TestInspectReturnsACopy
- **Broken on purpose:** `serveInspect` handing over the function's map;
  the copy made in `inspectNow`, on the caller's goroutine, which copied
  what the process had changed meanwhile: each failed
  TestInspectReturnsACopy.

## I42 A context names its process, and its message its sender

A process's `Context` carries the process, which `Self` returns, and so
does every context made from it; of a context of no process `Self` is nil,
whose send or call fails, as a nil `Caller`'s does. `Msg.Context` carries the message's sender,
which `Sender` returns, and its metadata over its parent's; the node's
`OnContext` hooks run on it in order, given the message's metadata, before
a call's deadline is set, and what they return is what it returns.

- **Enforced by:** `newProc` puts the process in its `ctx`; `Msg.Context`,
  `msgContext`; `toMsg` gives a `Msg` its node;
  `Process.origin`, `Send` and `Call` (a nil sender)
- **Guards:** TestAContextCarriesItsProcessAndSender,
  TestOnContextHooksMakeTheHandlersContext
- **Broken on purpose:** `newProc` without the process in its `ctx`:
  TestAContextCarriesItsProcessAndSender. `msgContext` not answering
  `Sender`: both. `toMsg` leaving the node unset, so no hook ran; the
  deadline left off: TestOnContextHooksMakeTheHandlersContext. `origin` of
  a nil `*Process` unchecked, or `Send` and `Call` of a nil `Caller`: a panic in
  TestAContextCarriesItsProcessAndSender.

## I43 Wait is answered after the process's other watchers

An exiting process sends its `Down` to every watcher that is not the node
itself before it answers the node's waiters: once `Wait` returns the
process's reason, a process of this node watching it has the `Down` in its
mailbox, and a peer's is on its link, so a call to a watcher made then
comes after its `Down`. A `Wait` that finds the process gone returns
`ErrNoProc` at once, and promises no such order.

- **Enforced by:** `terminate` puts the node's own watchers, a `Wait`'s,
  last
- **Guards:** TestWaitIsAnsweredAfterTheOtherWatchers
- **Broken on purpose:** `terminate` answering every watcher in the map's
  order: TestWaitIsAnsweredAfterTheOtherWatchers, in 18 runs of 20, as
  the map's order puts the waiter last about one time in 33.

## I44 A node numbers its processes in spawn order

Of two processes a node spawns, the one whose spawn began once the other's
had returned has the larger `PID.ID`, whether the node, a process or
`SpawnMonitor` spawned it; and each is above the node's own, 0. A node's
next incarnation numbers from the start again: what orders two of a node's
processes is the incarnation, then the ID.

- **Enforced by:** `newProc` takes each ID from the node's `nextID`, which
  only grows
- **Guards:** TestIDsGrowInSpawnOrder
- **Broken on purpose:** `newProc` counting down from `math.MaxUint32`:
  TestIDsGrowInSpawnOrder.

## I45 A frame is dispatched as its dialer sent it, whole or not at all

A frame a link reads is dispatched as `proto.Unmarshal` decodes it into a
`Frame`, unknown fields dropped: each envelope, in order, with its body's
type, which it gives by its number among those the link's frames have named in
`body_types`. A frame the dialer writes is so dispatched as its envelopes were
queued. A frame that `proto.Unmarshal` does not decode, or whose envelope
gives a number no type has yet, ends the link, and none of its envelopes is
dispatched, not even those before the one at fault.

- **Enforced by:** `frameIn`, whose `envelopes` parses the whole frame
  before `deliver` dispatches any of it (`parseEnvelope`, `consumeTag`,
  `text`) and finds each body's type among those `addType` kept;
  `frameEncoder`, which writes a frame as protobuf does, and numbers a type
  only with an envelope that goes in the frame naming it (`fit`);
  `frameCodec.Marshal`, which writes a frame once
- **Guards:** FuzzFrame, TestAFrameThatDoesNotDecodeIsNotDispatched,
  TestAFrameTheDialerWritesReadsBackAsSent, TestALinkNamesABodyTypeOnce,
  TestTheCodecWritesOnlyTheFrameItsEncoderBuilt
- **Broken on purpose:** `consumeTag` taking a field number past the
  largest: FuzzFrame. `text` taking what is not UTF-8: FuzzFrame,
  TestAFrameThatDoesNotDecodeIsNotDispatched. The reader dispatching the
  envelopes parsed before one that did not decode:
  TestAFrameThatDoesNotDecodeIsNotDispatched. `envelopes` taking a number
  one past the types named: TestALinkKeepsTheBodyTypesItsFramesName. The
  dialer writing `to_id` as `from_id`: FuzzFrame,
  TestAFrameTheDialerWritesReadsBackAsSent. The dialer numbering types anew
  each frame, or one that did not fit: TestALinkNamesABodyTypeOnce. The
  codec writing a frame twice: TestTheCodecWritesOnlyTheFrameItsEncoderBuilt.

## I46 A process's name and its PID come and go as one

Once `Whereis` finds a process by its name, `Node.Process` finds it by its
PID, and sends and watches by either reach it; once its PID no longer finds
it, its name does not either. Deliveries look both up without a lock, and
a spawn and an exit write them one after the other.

- **Enforced by:** `admitChild` and `terminate` write `procs` and `names`
  under `n.mu`, a name stored before its PID and deleted before it, so that
  a name is held without its PID only while a spawn holds `n.mu`;
  `procTable.load` and `registry.load` read with no lock what they find,
  and read again under `n.mu`, once such a write is done, what they miss
- **Guards:** TestANameAndItsPIDComeAndGoAsOne
- **Broken on purpose:** `registry.load` reading once, with no lock:
  TestANameAndItsPIDComeAndGoAsOne fails in 10 runs of 10 on 2, 4 and 8
  CPUs, never on 1, its name found before its PID on a spawn. With the
  PID stored first, so that only an exit is torn: the same, its PID gone
  before its name. `procTable.load` reading once, `procs` a table of slots
  since 2026-12-11: the same, in 10 runs of 10 on 2, 4 and 8 CPUs, and in
  none on one. `terminate` deleting the PID first, as it did until
  2026-12-11, lets a `Whereis` between the two deletes find a name whose
  PID is gone: no test fails, as one that finds the name just before the
  exit gives the same answers.

## I47 A snapshot shows the calls a process waits on

`Info.CallsInFlight` counts the calls made as the process, from any of its
goroutines, that have not returned, and `Info.Calls` has the 16 oldest of
them, oldest first: whom each is to, its request's type and when it began. A
call leaves both however it ends. `Info.Unanswered` counts the calls to the
process that it has not answered, queued or taken, whether their callers
still wait or not. A snapshot never reads a request, which is the callee's
while the call is in flight.

- **Enforced by:** `doCall`, which defers `callEnds` of what `callBegins`
  listed; both, and `callInfos`, under the process's `mu`, where the call's
  start is read too; `callBegins` keeping the request's type by name;
  `info`, which counts `open`
- **Guards:** TestCallsAProcessWaitsOn, TestManyCallsAProcessWaitsOn,
  TestCallsNotAnswered, TestSnapshotsWhileAProcessCalls
- **Broken on purpose:** `callEnds` leaving the newer call linked to the one
  that ended: TestManyCallsAProcessWaitsOn, TestSnapshotsWhileAProcessCalls;
  the older one: TestCallsAProcessWaitsOn. `callEnds` only for a call that
  was answered, or `callInfos` newest first: TestCallsAProcessWaitsOn. Every
  call in a snapshot: TestManyCallsAProcessWaitsOn. Only what is queued
  counted as not answered: TestCallsNotAnswered. An entry reused as its last
  call left it, or the start read before the lock is taken:
  TestSnapshotsWhileAProcessCalls. A call listed without the lock: the same,
  TestManyCallsAProcessWaitsOn and three more. The request kept, its type
  read by the snapshot: TestSnapshotsWhileAProcessCalls has a data race, then
  hung, as protobuf panicked on the request that the callee reset. A call's
  start counted from the process's, rather than back from the snapshot's
  clock: no test fails, as none can set the clock or have the machine sleep.

## I48 An exit comes before queued mail

Once a process's `Context` has ended, by `Exit`, a link or `Stop`, its next
`Receive` reports the exit, whatever is queued. Only the first such report
comes ahead of mail: a process that receives again takes its mail, then
hears of the exit each time there is none.

- **Enforced by:** `end` and `Stop` call `exitComing` before the ctx ends;
  `receive` takes nothing from the mailbox while an exit is due, whether it
  has just been called or wakes from a wait, until it has reported it, and
  a timeout that passes meanwhile waits for the ctx to end, and reports the
  exit in its place
- **Guards:** TestALinksExitAndItsTargetsLastMessage,
  TestATimeoutWaitsForAnExitThatIsComing,
  TestAWaitingProcessHearsOfItsExitBeforeMail,
  TestAnExitComesBeforeQueuedMail, TestAnExitIsDueBeforeTheContextEnds,
  TestAnExitThatIsComingHoldsMailBack
- **Broken on purpose:** `receive` taking mail though an exit is due, as it
  is called: TestALinksExitAndItsTargetsLastMessage,
  TestATimeoutWaitsForAnExitThatIsComing,
  TestAnExitComesBeforeQueuedMail, and TestMailLeftBehindByAnExit; as it
  wakes:
  TestAWaitingProcessHearsOfItsExitBeforeMail,
  TestAnExitThatIsComingHoldsMailBack. Every exit reported ahead of mail,
  not the first alone, or one never noted as reported:
  TestAnExitComesBeforeQueuedMail. `Stop` not calling `exitComing`:
  TestAnExitComesBeforeQueuedMail, TestAnExitIsDueBeforeTheContextEnds.
  `end` or `Stop` calling it once the ctx had ended: nothing failed;
  TestAnExitIsDueBeforeTheContextEnds was written. A timeout reported
  though an exit is due: TestATimeoutWaitsForAnExitThatIsComing.

## I49 Trimming a mailbox never discards mail

`Process.TrimMailbox`, called on the process's goroutine, releases both
buffers and reports true if the mailbox is empty. Otherwise it leaves the
mailbox alone and reports false.

- **Enforced by:** `mailbox.trim` checks the producers' batch under the
  queue lock and the consumer's unread items before resetting both buffers
  and the cursor
- **Guards:** TestTrimMailbox, TestTrimReleasesBothBuffers, TestTrimWhileSending
- **Broken on purpose:** ignoring either batch: TestTrimMailbox. Keeping
  either buffer: TestTrimReleasesBothBuffers. Without the lock:
  TestTrimWhileSending reports a data race.

## What this map leaves open

- Breaks that change nothing a test can see, for mutation testing to mark
  equivalent or kill:
  - `judgeMember` keeping `epochs` for an incarnation Membership reports
    newer: both ends count on from the old count rather than from 0, and
    still agree (TestBothEndsCountTheSameSessions passes).
  - A link's writer started without `unlabelled`: the dial's goroutine that
    starts it is unlabelled already, so it inherits nothing; the same holds
    of the inbound reader, which starts on gRPC's handler goroutine.
  - `readFrames` selecting on its stream's context: it would drop only frames
    of a peer that cancelled its stream, and gRPC's server may return that
    cancel from `RecvMsg` ahead of frames still buffered anyway (its
    `recvBufferReader` selects between the two). What I07 promises holds
    either way; that "a peer's cancel is seen through RecvMsg, after
    everything that preceded it" does not, for a cancelled stream. A stream the peer
    half-closes, as `Stop` does, ends with `io.EOF` after every frame.
- `inLink.deliver` dispatching a frame's replies ahead of its other
  envelopes breaks I35 only until it has dispatched the rest of the
  frame, which it does in one pass: nothing failed in 10 runs on each of
  1, 2, 4 and 8 CPUs. Reordering the batch before it is split into
  frames (`writeLoop`) is what the guard sees.
- The lock order beyond hooks (I23): taking two of its locks the other way
  deadlocks only when two goroutines interleave, which `-race` does not
  report and no deterministic test shows. The stress run is what would.
- Guards that hang rather than fail: some breaks of I05, I12, I23 and I28
  end the run at `-timeout`, or in synctest's deadlock panic, which stops
  the package there; a hung test is named as a guard only where it hangs
  for the invariant's sake.
