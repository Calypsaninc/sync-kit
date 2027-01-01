package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.outbox.testing.InMemoryOutboxStore
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactly
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.microseconds
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

private val n1 = ItemRef("notes", "n1")

class OutboxTest :
    FunSpec({
        context("making an edit") {
            test("it is stored as made, in the channel's form") {
                val device = device()
                val id = device.edit("hello", kind = EditKind.CREATE)
                device.stored(id) shouldBe QueuedEdit(id, "ann", n1, EditKind.CREATE, "\"hello\"", device.now)
            }

            test("its time is in whole milliseconds, so a database gives back what it was given") {
                val device = device()
                device.now += 700.microseconds
                val id = device.edit("hello")
                device.stored(id).queuedAt shouldBe Instant.fromEpochMilliseconds(1_000_000)
            }

            test("if the change on the device fails, nothing is queued and nothing is announced") {
                val device = device()
                val before = device.outbox.newWork.value
                shouldThrow<IllegalStateException> { device.edit("hello") { error("disk full") } }
                device.store.edits("ann", EditState.WAITING) shouldBe []
                device.outbox.newWork.value shouldBe before
            }

            test("newWork ticks only once the edit can be found") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store).signIn()
                val before = device.outbox.newWork.value
                store.beforeCommit = { device.outbox.newWork.value shouldBe before }
                device.edit("hello")
                device.outbox.newWork.value shouldBe before + 1
            }

            test("a channel or a kind that was not declared is refused") {
                val device = device()
                val stranger =
                    OutboxChannel("notes", String.serializer(), setOf(EditKind.UPDATE), isSafeToRepeat = true)
                shouldThrow<IllegalArgumentException> { device.edit("hello", channel = stranger) }
                shouldThrow<IllegalArgumentException> { device.edit("pay", channel = payments) }
            }

            test("two channels can't share a name") {
                shouldThrow<IllegalArgumentException> {
                    Outbox(InMemoryOutboxStore(), [notes, notes], { accepted }, Json, Clock.System, { "" })
                }
            }

            test("edits of one item made in the same instant keep their order") {
                val device = device()
                val ids = [device.edit("1"), device.edit("2"), device.edit("3")]
                device.store.editsOf("ann", n1).map { it.id } shouldBe ids
                ids.map { device.stored(it).queuedAt - device.now } shouldBe
                    [Duration.ZERO, 1.milliseconds, 2.milliseconds]
            }

            test("one that replaces takes the place of its own kind only, given-up ones included") {
                val device = device()
                device.answer = { failing(FailureMeaning.REFUSED) }
                device.edit("refused")
                val _ = device.outbox.sendWave()
                val create = device.edit("create", kind = EditKind.CREATE)
                device.edit("older")
                val other = device.edit("other item", item = "n2")
                val latest = device.edit("latest", replacesQueued = true)
                device.store.editsOf("ann", n1).map { it.id } shouldBe [create, latest]
                device.stored(other).payload shouldBe "\"other item\""
            }
        }

        context("sending") {
            test("one edit of each item goes per wave, oldest first") {
                val device = device()
                device.edit("a1", item = "a")
                device.now += 1.seconds
                device.edit("b1", item = "b")
                device.edit("a2", item = "a")
                device.outbox.sendWave() shouldBe
                    Wave(sent = [ItemRef("notes", "a"), ItemRef("notes", "b")], stillWaiting = 1)
                device.outbox.sendWave().stillWaiting shouldBe 0
                device.sent shouldContainExactly ["\"a1\"", "\"b1\"", "\"a2\""]
            }

            test("an edit behind one that failed waits for it") {
                val device = device()
                device.edit("first")
                device.edit("second")
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                repeat(3) { val _ = device.outbox.sendWave() }
                device.sent.distinct() shouldBe ["\"first\""]
            }

            test("waves at the same time never send an edit twice") {
                val device = device()
                repeat(20) { device.edit("e$it", item = "n$it") }
                device.answer = {
                    yield()
                    accepted
                }
                coroutineScope { (1..5).map { async { device.outbox.sendWave() } }.awaitAll() }
                device.sent.size shouldBe 20
                device.sent.distinct().size shouldBe 20
            }

            test("with nobody signed in nothing is sent, and nothing is lost") {
                val device = Device()
                val id = device.edit("hello")
                device.outbox.sendWave() shouldBe Wave()
                device.signIn()
                device.outbox.signedInAs(null)
                device.outbox.sendWave() shouldBe Wave()
                device.sent shouldBe []
                device.stored(id).payload shouldBe "\"hello\""
            }

            test("an edit is never sent as somebody else, even one saved after they signed out") {
                val device = device()
                device.edit("ann's")
                device.outbox.signedInAs("bea")
                device.edit("ann's, saved late", person = "ann")
                device.outbox.sendWave() shouldBe Wave()
                device.outbox.signedInAs("bea")
                device.store.edits("ann", EditState.WAITING) shouldBe []
            }

            test("signing out in the middle of a wave stops the rest of it") {
                val device = device()
                device.edit("a", item = "a")
                device.edit("b", item = "b")
                device.answer = {
                    device.outbox.signedInAs(null)
                    accepted
                }
                val _ = device.outbox.sendWave()
                device.sent shouldBe ["\"a\""]
            }

            test("an edit is looked up and marked as sending in one transaction, so nothing can remove it in between") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store).signIn()
                val id = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                val _ = device.outbox.sendWave()
                store.wereTogether("find $id", "SENDING $id") shouldBe true
            }

            test("an older edit sent again during a wave still goes before a newer one of its item") {
                val device = device()
                val older = device.edit("older", item = "b")
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                device.edit("first", item = "a")
                device.now += 1.seconds
                device.edit("newer", item = "b")
                device.sent.clear()
                device.answer = { edit ->
                    if (edit.item.id == "a") device.outbox.retry(older)
                    accepted
                }
                val _ = device.outbox.sendWave()
                val _ = device.outbox.sendWave()
                val _ = device.outbox.sendWave()
                device.sent shouldBe ["\"first\"", "\"older\"", "\"newer\""]
            }

            test("a slow sign-in doesn't remove what the next person has made since") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store)
                val cleaningUp = CompletableDeferred<Unit>()
                val mayGoOn = CompletableDeferred<Unit>()
                store.beforeCleanUp = { owner ->
                    if (owner == "ann") {
                        cleaningUp.complete(Unit)
                        mayGoOn.await()
                    }
                }
                coroutineScope {
                    launch { device.signIn() }
                    cleaningUp.await()
                    val bea =
                        launch {
                            device.outbox.signedInAs("bea")
                            device.edit("bea's", person = "bea")
                        }
                    // Long enough for her edit to be saved, if nothing makes her wait.
                    val _ = withTimeoutOrNull(50.milliseconds) { bea.join() }
                    mayGoOn.complete(Unit)
                }
                store.edits("bea", EditState.WAITING).map { it.payload } shouldBe ["\"bea's\""]
            }

            test("an edit let go of or replaced before its turn is not sent") {
                val device = device()
                device.edit("a", item = "a")
                val dismissed = device.edit("b", item = "b")
                device.answer = {
                    device.outbox.dismiss(dismissed)
                    accepted
                }
                device.outbox.sendWave().sent shouldBe [ItemRef("notes", "a")]
                device.sent shouldBe ["\"a\""]
            }

            test("an edit replaced while on its way stays gone when its send fails") {
                val device = device()
                device.edit("old")
                val sending = CompletableDeferred<Unit>()
                val replaced = CompletableDeferred<Unit>()
                device.answer = {
                    sending.complete(Unit)
                    replaced.await()
                    failing(FailureMeaning.SERVER_TROUBLE)
                }
                coroutineScope {
                    launch { val _ = device.outbox.sendWave() }
                    sending.await()
                    device.edit("new", replacesQueued = true)
                    replaced.complete(Unit)
                }
                device.store.editsOf("ann", n1).map { it.payload } shouldBe ["\"new\""]
            }

            test("a cancelled wave is cancelled, and its edit is sent again in the next one") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { throw CancellationException("stopped") }
                shouldThrow<CancellationException> { device.outbox.sendWave() }
                (n1 in device.outbox.unsentItems("ann")) shouldBe true
                device.outbox
                    .waiting()
                    .first()
                    .map { it.id } shouldBe [id]
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                val _ = device.outbox.sendWave()
                device.stored(id).mayHaveLanded shouldBe true
                device.answer = { accepted }
                device.outbox.sendWave().sent shouldBe [n1]
            }
        }

        context("failing") {
            test("not reaching the server costs nothing, however often it happens") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                repeat(50) { device.outbox.sendWave() shouldBe Wave(unanswered = 1, stillWaiting = 1) }
                device.stored(id).failures shouldBe 0
                device.stored(id).mayHaveLanded shouldBe false
                device.answer = { accepted }
                device.outbox.sendWave().sent shouldBe [n1]
            }

            test("a lost answer keeps an edit that is safe to repeat, and gives up one that isn't") {
                val device = device()
                val note = device.edit("note")
                val payment = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                device.answer = { failing(FailureMeaning.NO_ANSWER) }
                device.outbox.sendWave() shouldBe
                    Wave(unanswered = 1, givenUp = 1, stillWaiting = 1, retryIn = 1.minutes)
                device.stored(note).state shouldBe EditState.WAITING
                device.stored(payment).state shouldBe EditState.GIVEN_UP
                for (id in [note, payment]) device.stored(id).mayHaveLanded shouldBe true
            }

            for (meaning in FailureMeaning.entries.filter { it.mayHaveLanded }) {
                test("an edit that must not be sent twice is given up after $meaning") {
                    val device = device()
                    val id = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                    device.answer = { failing(meaning) }
                    device.outbox.sendWave() shouldBe Wave(givenUp = 1)
                    device.stored(id).mayHaveLanded shouldBe true
                }
            }

            test("an edit that must not be sent twice waits as usual when it never left") {
                val device = device()
                val id = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                device.outbox.sendWave() shouldBe Wave(unanswered = 1, stillWaiting = 1)
                device.stored(id).state shouldBe EditState.WAITING
            }

            test("one interrupted on its way is not sent again unless the person asks") {
                val device = device()
                val id = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                val item = ItemRef("payments", "n1")
                device.answer = {
                    (item in device.outbox.unsentItems("ann")) shouldBe true
                    throw CancellationException("the app was closed")
                }
                shouldThrow<CancellationException> { device.outbox.sendWave() }

                val restarted = Device(device.store).apply { now = device.now }.signIn()
                val before = restarted.outbox.newRepairs.value
                restarted.outbox.sendWave() shouldBe Wave(givenUp = 1)
                restarted.sent shouldBe []
                restarted.stored(id).mayHaveLanded shouldBe true
                restarted.stored(id).lastError shouldBe "SEND_INTERRUPTED"
                restarted.outbox.repairs("ann").map { it.item } shouldBe [item]
                restarted.outbox.newRepairs.value shouldBe before + 1

                restarted.outbox.retry(id)
                restarted.outbox.sendWave().sent shouldBe [item]
            }

            test("an answer that arrives as the wave is cancelled is still kept") {
                val device = device()
                val id = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                coroutineScope {
                    val wave = launch(start = CoroutineStart.LAZY) { val _ = device.outbox.sendWave() }
                    device.answer = {
                        wave.cancel()
                        accepted
                    }
                    wave.join()
                }
                device.sent.size shouldBe 1
                device.store.find(id) shouldBe null
            }

            test("that an edit may have landed is never forgotten") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { failing(FailureMeaning.NO_ANSWER) }
                val _ = device.outbox.sendWave()
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                val _ = device.outbox.sendWave()
                device.stored(id).mayHaveLanded shouldBe true
            }

            for (meaning in [FailureMeaning.REFUSED, FailureMeaning.UNREADABLE_ANSWER]) {
                test("$meaning gives the edit up at once and owes its item a repair") {
                    val device = device()
                    val id = device.edit("hello")
                    val before = device.outbox.newRepairs.value
                    device.answer = { failing(meaning) }
                    device.outbox.sendWave() shouldBe Wave(givenUp = 1)
                    val given = device.stored(id)
                    given.state shouldBe EditState.GIVEN_UP
                    given.lastError shouldBe meaning.name
                    given.mayHaveLanded shouldBe meaning.mayHaveLanded
                    device.outbox.repairs("ann").map { it.item } shouldBe [n1]
                    device.outbox.newRepairs.value shouldBe before + 1
                }
            }

            test("server trouble is tried again after 2 s, 10 s, 1 min, 5 min and 30 min, then given up") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { failing(FailureMeaning.SERVER_TROUBLE) }
                for (wait in [2.seconds, 10.seconds, 1.minutes, 5.minutes, 30.minutes]) {
                    device.outbox.sendWave() shouldBe Wave(troubled = 1, stillWaiting = 1, retryIn = wait)
                    device.outbox.repairs("ann") shouldBe []
                    device.now += wait
                }
                device.outbox.sendWave() shouldBe Wave(givenUp = 1)
                device.stored(id).state shouldBe EditState.GIVEN_UP
                device.outbox.repairs("ann").size shouldBe 1
            }

            test("a sender that throws counts as server trouble, and the others still go") {
                val device = device()
                val id = device.edit("bad", item = "a")
                device.edit("good", item = "b")
                device.answer = { if (it.item.id == "a") error("broken") else accepted }
                val wave = device.outbox.sendWave()
                wave.sent shouldBe [ItemRef("notes", "b")]
                wave.troubled shouldBe 1
                device.stored(id).lastError shouldBe "IllegalStateException"
            }
        }

        context("a sender that runs out of time") {
            test("counts as no answer, and the others still go") {
                val device = device()
                device.edit("slow", item = "a")
                val payment = device.edit("slow", kind = EditKind.CREATE, channel = payments)
                device.edit("good", item = "b")
                device.answer = {
                    if (it.payload == "\"slow\"") withTimeout(1.milliseconds) { awaitCancellation() } else accepted
                }
                device.outbox.sendWave() shouldBe
                    Wave(
                        sent = [ItemRef("notes", "b")],
                        unanswered = 1,
                        givenUp = 1,
                        stillWaiting = 1,
                        retryIn = 1.minutes,
                    )
                device.stored(payment).lastError shouldBe "TimeoutCancellationException"
            }

            test("is not blamed when it is the wave that ran out of time") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { awaitCancellation() }
                shouldThrow<TimeoutCancellationException> {
                    withTimeout(20.milliseconds) { device.outbox.sendWave() }
                }
                val stopped = device.stored(id)
                stopped.state shouldBe EditState.SENDING
                stopped.lastError shouldBe null
                stopped.failures shouldBe 0
                val restarted = Device(device.store).signIn()
                restarted.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                val _ = restarted.outbox.sendWave()
                restarted.stored(id).mayHaveLanded shouldBe true
            }
        }

        context("waiting to try again") {
            test("a try made ahead of the wait costs nothing, even if the wait is over when the answer comes") {
                val device = device()
                val id = device.edit("hello")
                device.haveTrouble(1)
                device.now -= 1.seconds
                device.answer = {
                    device.now += 3.seconds
                    failing(FailureMeaning.SERVER_TROUBLE)
                }
                val _ = device.outbox.sendWave(ignoringWaits = true)
                device.stored(id).failures shouldBe 1
            }

            test("the time of a failed or interrupted try is in whole milliseconds") {
                val device = device()
                device.now += 700.microseconds
                val note = device.edit("note")
                val payment = device.edit("pay", kind = EditKind.CREATE, channel = payments)
                device.answer = { edit ->
                    if (edit.id == payment) throw CancellationException("stopped")
                    failing(FailureMeaning.SERVER_TROUBLE)
                }
                shouldThrow<CancellationException> { device.outbox.sendWave() }
                val _ = device.outbox.sendWave()
                for (id in [note, payment]) {
                    device.stored(id).lastTriedAt shouldBe Instant.fromEpochMilliseconds(1_000_000)
                }
            }

            test("a wave passes over an edit that is waiting and those behind it, but nothing else") {
                val device = device()
                device.edit("first")
                device.edit("behind")
                device.haveTrouble(1)
                device.now -= 1.seconds
                device.sent.clear()
                device.answer = { accepted }
                // Clears what counts as just edited.
                val _ = device.outbox.sendWave()
                device.edit("elsewhere", item = "n2")
                device.outbox.sendWave() shouldBe Wave(sent = [ItemRef("notes", "n2")], stillWaiting = 2, retryIn = 1.seconds)
            }

            test("trying ahead of the wait costs nothing when it fails, and the wait goes on") {
                val device = device()
                val id = device.edit("hello")
                device.haveTrouble(1)
                val before = device.stored(id)
                device.now -= 1.seconds
                device.outbox.sendWave(ignoringWaits = true) shouldBe
                    Wave(troubled = 1, stillWaiting = 1, retryIn = 1.seconds)
                device.stored(id).failures shouldBe before.failures
                device.stored(id).lastTriedAt shouldBe before.lastTriedAt
            }

            test("a new edit of the item is still that reason if the queue can't be read at first") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store).signIn()
                device.edit("first")
                device.haveTrouble(1)
                device.answer = { accepted }
                device.edit("second")
                store.beforeRead = { state -> check(state != EditState.WAITING) { "the disk is broken" } }
                shouldThrow<IllegalStateException> { device.outbox.sendWave() }
                store.beforeRead = {}
                device.now -= 1.seconds
                device.outbox
                    .sendWave()
                    .sent.size shouldBe 1
            }

            test("a new edit of the item is reason to try the waiting one at once") {
                val device = device()
                device.edit("first")
                device.haveTrouble(1)
                device.now -= 1.seconds
                device.sent.clear()
                device.edit("second")
                val _ = device.outbox.sendWave()
                device.sent shouldBe ["\"first\""]
            }

            test("an edit that was due and got no answer is due again in a minute") {
                val device = device()
                device.edit("hello")
                device.haveTrouble(1)
                device.answer = { failing(FailureMeaning.NOT_DELIVERED) }
                device.outbox.sendWave() shouldBe Wave(unanswered = 1, stillWaiting = 1, retryIn = 1.minutes)
            }

            test("a clock set back doesn't leave an edit waiting for it to catch up") {
                val device = device()
                device.edit("hello")
                device.haveTrouble(3)
                device.now -= 10.days
                device.answer = { accepted }
                device.outbox.sendWave().sent shouldBe [n1]
            }

            test("a restarted app goes on with the waits of the one before it") {
                val device = device()
                device.edit("hello")
                device.haveTrouble(1)
                val restarted = Device(device.store).apply { now = device.now - 1.seconds }.signIn()
                restarted.outbox.sendWave() shouldBe Wave(stillWaiting = 1, retryIn = 1.seconds)
            }
        }

        context("after giving up") {
            test("sending it again gives it all its tries back") {
                val device = device()
                val id = device.edit("hello")
                device.haveTrouble(6)
                device.outbox
                    .givenUp()
                    .first()
                    .map { it.id } shouldBe [id]
                device.outbox.retry(id)
                device.outbox
                    .waiting()
                    .first()
                    .map { it.id } shouldBe [id]
                device.outbox.sendWave() shouldBe Wave(troubled = 1, stillWaiting = 1, retryIn = 2.seconds)
                device.now += 2.seconds
                device.answer = { accepted }
                device.outbox.sendWave().sent shouldBe [n1]
            }

            test("letting it go removes it and owes its item a repair") {
                val device = device()
                val id = device.edit("hello")
                device.outbox.dismiss(id)
                device.store.find(id) shouldBe null
                device.outbox.repairs("ann").map { it.item } shouldBe [n1]
            }

            test("a repair settled late leaves the newer one") {
                val device = device()
                device.outbox.dismiss(device.edit("one"))
                val older = device.outbox.repairs("ann").single()
                device.outbox.dismiss(device.edit("two"))
                device.outbox.settle(older)
                val newer = device.outbox.repairs("ann").single()
                device.outbox.settle(newer)
                device.outbox.repairs("ann") shouldBe []
            }

            test("an accepted edit owes its item a repair, even if the wave is stopped right after") {
                val device = device()
                device.edit("accepted", item = "a")
                device.edit("stopped", item = "b")
                val before = device.outbox.newRepairs.value
                device.answer = { if (it.item.id == "b") throw CancellationException("stopped") else accepted }
                shouldThrow<CancellationException> { device.outbox.sendWave() }
                device.outbox.repairs("ann").map { it.item } shouldBe [ItemRef("notes", "a")]
                device.outbox.newRepairs.value shouldBe before + 1
            }

            test("an accepted edit is removed and its repair stored in one transaction, so neither is lost") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store).signIn()
                val id = device.edit("hello", item = "a")
                val _ = device.outbox.sendWave()
                store.wereTogether("delete $id", "repair a") shouldBe true
            }

            test("signing in announces the repairs of before") {
                val device = Device()
                val before = device.outbox.newRepairs.value
                device.signIn()
                device.outbox.newRepairs.value shouldBe before + 1
            }

            test("expired edits are found and removed in one transaction, so one sent again meanwhile is kept") {
                val store = RecordingStore(InMemoryOutboxStore())
                val device = Device(store).signIn()
                val id = device.edit("hello")
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                device.now += 31.days
                val _ = device.outbox.sendWave()
                store.find(id) shouldBe null
                store.wereTogether("read GIVEN_UP", "delete $id") shouldBe true
            }

            test("the server's version may replace the item once no edit of it is waiting") {
                val device = device()
                device.edit("hello")
                (n1 in device.outbox.unsentItems("ann")) shouldBe true
                (ItemRef("notes", "n2") in device.outbox.unsentItems("ann")) shouldBe false
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                (n1 in device.outbox.unsentItems("ann")) shouldBe false
            }

            test("the items it may have made are known, and only those") {
                val device = device()
                for ([at, kind] in EditKind.entries.filter { it != EditKind.DELETE }.withIndex()) {
                    device.edit("hello", item = "n$at", kind = kind)
                }
                device.outbox.givenUpNewItems("ann") shouldBe emptySet()
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                // The one in the middle was only changed.
                device.outbox.givenUpNewItems("ann") shouldBe setOf(ItemRef("notes", "n0"), ItemRef("notes", "n2"))
                device.outbox.givenUpNewItems("bea") shouldBe emptySet()
            }

            test("one that may have been meant to make its item is never forgotten by itself") {
                for (kind in [EditKind.CREATE, EditKind.UPSERT]) {
                    val device = device()
                    val id = device.edit("hello", kind = kind)
                    device.answer = { failing(FailureMeaning.REFUSED) }
                    val _ = device.outbox.sendWave()
                    device.now += 365.days
                    val _ = device.outbox.sendWave()
                    device.stored(id).state shouldBe EditState.GIVEN_UP
                }
            }

            test("it is forgotten 30 days after its last try, and not before") {
                val device = device()
                val id = device.edit("hello")
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                device.now += 30.days
                val _ = device.outbox.sendWave()
                device.stored(id).state shouldBe EditState.GIVEN_UP
                device.now += 1.milliseconds
                val _ = device.outbox.sendWave()
                device.store.find(id) shouldBe null
            }
        }
    })
