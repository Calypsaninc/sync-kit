package com.calypsan.synckit.client

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.testing.InMemoryOutboxStore
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.core.test.testCoroutineScheduler
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.comparables.shouldBeLessThan
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.time.asClock

private val done = SyncResult.Success(Unit)

private val offline = SyncResult.Failure(Offline)

/** A second kind of thing in the app. The server answers for it with the same rows. */
private fun labels() = SyncDomain(SyncDomainKey("tags", Note.serializer()), MemoryTable())

private object Trouble : SyncFailure {
    override val code: String get() = "TROUBLE"
    override val meaning: FailureMeaning get() = FailureMeaning.SERVER_TROUBLE
}

/** A queue that can't be read while [isBroken], and can't note anything while [isFull]. */
private class BrokenStore(
    private val edits: OutboxStore = InMemoryOutboxStore(),
) : OutboxStore by edits {
    var isBroken = false
    var isFull = false

    override suspend fun update(edit: QueuedEdit) {
        check(!isFull) { "the disk is full" }
        edits.update(edit)
    }

    override suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit> {
        check(!isBroken) { "the disk is broken" }
        return edits.edits(owner, state)
    }
}

class SyncLoopTest :
    FunSpec({
        // The waits are simulated, so that tests of minutes take no time.
        coroutineTestScope = true

        context("running") {
            test("it brings the device up to date at once, without being asked") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"))
                phone.syncing { phone.shown().keys shouldBe setOf("a", "b", "c") }
            }

            test("it looks again every 15 minutes, also when finished edits keep it busy") {
                val phone = phone()
                phone.syncing {
                    phone.server.has(Note("a", 1, "A"))
                    repeat(16) { minute ->
                        delay(1.minutes)
                        phone.edit("mine", "$minute")
                        phone.send()
                    }
                    phone.shown()["a"] shouldBe "A"
                    phone.server.askedWhatChanged.size shouldBe 2
                }
            }

            test("stopped, it does nothing more, and it can be started again") {
                val phone = phone()
                val loop = phone.loop()
                phone.syncing(loop) {}
                phone.server.has(Note("a", 1, "A"))
                delay(60.minutes)
                phone.server.askedWhatChanged.size shouldBe 1
                phone.syncing(loop) { phone.shown() shouldBe mapOf("a" to "A") }
            }

            test("started twice, the second waits until the first has stopped") {
                val phone = phone()
                val loop = phone.loop()
                coroutineScope {
                    val first = launch { loop.run("ann") }
                    val second = launch { loop.run("ann") }
                    delay(aMoment)
                    phone.server.askedWhatChanged.size shouldBe 1
                    first.cancelAndJoin()
                    delay(aMoment)
                    phone.server.askedWhatChanged.size shouldBe 2
                    second.cancelAndJoin()
                }
            }
        }

        test("the time between two looks can't be nothing, or it would never stop asking") {
            val phone = phone()
            for (every in [0.minutes, (-1).minutes]) {
                shouldThrow<IllegalArgumentException> { SyncLoop(phone.client, phone.outbox, [phone.notes], every) }
            }
        }

        context("what changed") {
            test("only the domains that have something new are asked for") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.changesAnswer = { SyncResult.Success(Changes(setOf("tags"))) }
                phone.syncing(phone.loop([phone.notes, labels()])) { phone.server.pulled shouldBe ["tags"] }
            }

            test("the server is told how far the device is") {
                val phone = phone()
                phone.store.saveProgress("ann", "notes", Progress(7))
                phone.syncing(phone.loop([phone.notes, labels()])) {
                    phone.server.askedWhatChanged shouldBe [mapOf("notes" to 7L, "tags" to 0L)]
                    phone.server.pulled.shouldBeEmpty()
                }
            }

            test("with a server that can't tell, every domain is asked for") {
                val phone = phone()
                val older =
                    object : SyncServer {
                        override suspend fun pull(
                            domain: String,
                            since: Long,
                            limit: Int,
                        ) = phone.server.pull(domain, since, limit)

                        override suspend fun read(
                            domain: String,
                            ids: List<String>,
                        ) = phone.server.read(domain, ids)
                    }
                val client = SyncClient(older, phone.store, phone.outbox, Json, appVersion = "1.0", clock = Clock.System)
                phone.syncing(SyncLoop(client, phone.outbox, [phone.notes, labels()])) {
                    phone.server.pulled shouldBe ["notes", "tags"]
                }
            }

            test("a domain this server doesn't have is skipped, and the rest counts as done") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.pullFailures["tags"] = SyncError.UnknownDomain("tags")
                phone.syncing(phone.loop([labels(), phone.notes])) { loop ->
                    loop.syncNow() shouldBe done
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }
        }

        context("sync now") {
            test("is done when what the server has is here") {
                val phone = phone()
                phone.syncing { loop ->
                    phone.server.has(Note("a", 1, "A"))
                    loop.syncNow() shouldBe done
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("a pass that had already begun doesn't count") {
                val phone = phone()
                val first = CompletableDeferred<Unit>()
                val second = CompletableDeferred<Unit>()
                phone.server.has(Note("a", 1, "A"))
                phone.server.beforePageArrives = { request -> if (request == 1) first.await() else second.await() }
                phone.syncing { loop ->
                    coroutineScope {
                        val answer = async { loop.syncNow() }
                        phone.server.has(Note("b", 2, "B"))
                        delay(aMoment)
                        first.complete(Unit)
                        delay(aMoment)
                        phone.shown().keys shouldBe setOf("a")
                        answer.isCompleted shouldBe false
                        second.complete(Unit)
                        answer.await() shouldBe done
                        phone.shown().keys shouldBe setOf("a", "b")
                    }
                }
            }

            test("asked for many times during a pass, one more pass answers all of them") {
                val phone = phone()
                val gate = CompletableDeferred<Unit>()
                phone.server.has(Note("a", 1, "A"))
                phone.server.beforeAnswer = { gate.await() }
                phone.syncing { loop ->
                    coroutineScope {
                        val answers = List(5) { async { loop.syncNow() } }
                        delay(aMoment)
                        gate.complete(Unit)
                        answers.forEach { it.await() shouldBe done }
                    }
                    phone.server.askedWhatChanged.size shouldBe 2
                }
            }

            test("says so when it didn't work") {
                val phone = phone()
                phone.server.changesAnswer = { offline }
                phone.syncing { loop -> loop.syncNow() shouldBe offline }
            }

            test("asked for before it runs, it waits for that") {
                val phone = phone()
                val loop = phone.loop()
                phone.server.has(Note("a", 1, "A"))
                coroutineScope {
                    val answer = async { loop.syncNow() }
                    delay(60.minutes)
                    answer.isCompleted shouldBe false
                    phone.syncing(loop) { answer.await() shouldBe done }
                }
            }
        }

        context("items that are owed a reading") {
            test("one whose edit is over is read at once, without asking what else changed") {
                val phone = phone()
                phone.syncing {
                    phone.edit("a", "mine")
                    phone.server.has(Note("a", 1, "theirs"))
                    phone.send()
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "theirs")
                    phone.server.askedWhatChanged.size shouldBe 1
                }
            }

            test("one whose edit ends while it is busy is read right after") {
                val phone = phone()
                val gate = CompletableDeferred<Unit>()
                phone.server.has(Note("b", 1, "B"))
                phone.server.beforeAnswer = { gate.await() }
                phone.syncing {
                    phone.edit("a", "mine")
                    phone.send()
                    phone.server.has(Note("a", 2, "theirs"))
                    delay(aMoment)
                    phone.server.read.shouldBeEmpty()
                    gate.complete(Unit)
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "theirs", "b" to "B")
                    phone.owed().shouldBeEmpty()
                }
            }

            test("trouble with them doesn't keep what is new from arriving, but it is reported") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.send()
                phone.server.has(Note("b", 1, "B"))
                phone.server.failsReading = "notes"
                phone.syncing { loop ->
                    loop.syncNow() shouldBe offline
                    phone.shown()["b"] shouldBe "B"
                }
            }
        }

        context("items that are owed a reading, in an app with more than one domain") {
            test("one in a domain this server doesn't have is no trouble, and stays owed") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.send()
                phone.server.failsReading = "notes"
                phone.server.readFailure = { SyncError.UnknownDomain("notes") }
                phone.syncing { loop ->
                    loop.syncNow() shouldBe done
                    phone.owed() shouldBe ["a"]
                }
            }

            test("an exception about one domain doesn't keep the others' items from being read") {
                val phone = phone()
                val labels = SyncDomain(SyncDomainKey("labels", Note.serializer()), MemoryTable()) { setOf(it.id) }
                phone.edit("a", "mine")
                phone.send()
                phone.server.has(Note("a", 1, "theirs"))
                phone.server.failsReading = "labels"
                phone.server.readFailure = { error("something Ann wrote") }
                phone.syncing(phone.loop([labels, phone.notes])) { loop ->
                    val failure = loop.syncNow().shouldBeInstanceOf<SyncResult.Failure>().failure
                    failure.meaning shouldBe FailureMeaning.SERVER_TROUBLE
                    phone.shown() shouldBe mapOf("a" to "theirs")
                    phone.owed() shouldBe ["a"]
                    phone.server.failsReading = null
                    loop.syncNow() shouldBe done
                    phone.owed().shouldBeEmpty()
                }
            }

            test("without an answer, the other domains are not tried, and everything stays owed") {
                for (reason in [Offline, NoAnswer]) {
                    val phone = phone()
                    val labels = SyncDomain(SyncDomainKey("labels", Note.serializer()), MemoryTable()) { emptySet() }
                    phone.edit("a", "mine")
                    phone.send()
                    phone.server.has(Note("a", 1, "theirs"))
                    phone.store.savePassedOver(PassedOver("ann", "labels", "l", appVersion = "0.9", error = "any"))
                    phone.server.failsReading = "labels"
                    phone.server.readFailure = { reason }
                    phone.client.readAgain("ann", [labels, phone.notes]) shouldBe SyncResult.Failure(reason)
                    phone.server.read.shouldBeEmpty()
                    phone.owed() shouldBe ["a"]
                }
            }
        }

        context("sending") {
            test("an edit is sent as soon as it is made, and then read again") {
                val phone = phone()
                phone.syncing {
                    phone.onSend = { phone.server.has(Note("a", 1, "as the server has it")) }
                    phone.edit("a", "mine")
                    delay(aMoment)
                    phone.sent shouldBe ["a"]
                    phone.shown() shouldBe mapOf("a" to "as the server has it")
                }
            }

            test("edits of one item follow each other without a wait") {
                val phone = phone()
                repeat(3) { phone.edit("a", "mine") }
                phone.syncing { phone.sent shouldBe ["a", "a", "a"] }
            }

            test("one that is refused lets the next one of its item go at once") {
                val phone = phone()
                phone.onSend = { phone.verdict = if (phone.sent.size == 1) SyncResult.Failure(SyncError.NotFound("notes", "a")) else done }
                repeat(2) { phone.edit("a", "mine") }
                phone.syncing {
                    phone.sent shouldBe ["a", "a"]
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("what was made before it started is sent after the first look at the server") {
                val phone = phone()
                phone.server.has(Note("b", 1, "B"))
                phone.edit("a", "mine")
                phone.syncing {
                    phone.sent shouldBe ["a"]
                    phone.shownWhenSent.last() shouldBe setOf("a", "b")
                }
            }

            test("a long first sync holds an edit up for 10 seconds at most") {
                val phone = phone()
                phone.server.has(Note("b", 1, "B"))
                phone.server.beforeAnswer = { awaitCancellation() }
                phone.edit("a", "mine")
                phone.syncing {
                    delay(9.seconds)
                    phone.sent.shouldBeEmpty()
                    delay(1.seconds)
                    phone.sent shouldBe ["a"]
                    phone.edit("c", "mine")
                    delay(aMoment)
                    phone.sent shouldBe ["a", "c"]
                }
            }

            test("with the connection back, what is new is fetched first and then the edits are sent") {
                val phone = phone()
                phone.syncing { loop ->
                    phone.goOffline()
                    phone.edit("a", "mine")
                    delay(1.seconds)
                    phone.comeBack()
                    phone.server.has(Note("b", 1, "B"))
                    loop.syncNow() shouldBe done
                    delay(aMoment)
                    phone.shownWhenSent.last() shouldBe setOf("a", "b")
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("it finds out by itself that the connection is back") {
                val phone = phone()
                phone.syncing {
                    phone.goOffline()
                    phone.edit("a", "mine")
                    delay(1.seconds)
                    phone.comeBack()
                    delay(5.seconds)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("a new edit is reason to see whether the connection is back, fetching first then too") {
                val phone = phone()
                phone.syncing {
                    phone.goOffline()
                    phone.edit("a", "mine")
                    delay(40.seconds)
                    phone.comeBack()
                    phone.server.has(Note("b", 1, "B"))
                    phone.edit("c", "mine")
                    delay(aMoment)
                    phone.shownWhenSent.last() shouldBe setOf("a", "b", "c")
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("with the connection back, an edit that was waiting because of trouble doesn't wait any longer") {
                val phone = phone(clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0)))
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing { loop ->
                    phone.edit("a", "mine")
                    delay(80.seconds)
                    phone.goOffline()
                    phone.edit("b", "mine")
                    delay(1.seconds)
                    phone.comeBack()
                    loop.syncNow()
                    delay(aMoment)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("that is so even if nothing could be tried while the connection was gone") {
                val phone = phone(clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0)))
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing { loop ->
                    phone.edit("a", "mine")
                    delay(80.seconds)
                    phone.goOffline()
                    phone.edit("a", "mine again")
                    delay(30.seconds)
                    phone.comeBack()
                    loop.syncNow()
                    delay(aMoment)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("that is so too if only fetching noticed that the connection was gone") {
                val phone = phone(clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0)))
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing { loop ->
                    phone.edit("a", "mine")
                    delay(80.seconds)
                    phone.goOffline()
                    loop.syncNow() shouldBe offline
                    delay(aMoment)
                    phone.comeBack()
                    loop.syncNow() shouldBe done
                    delay(aMoment)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("the first edit after an outage that only fetching noticed comes after a fetch too") {
                val phone = phone()
                phone.syncing { loop ->
                    phone.goOffline()
                    loop.syncNow() shouldBe offline
                    delay(aMoment)
                    phone.comeBack()
                    phone.server.has(Note("b", 1, "B"))
                    phone.edit("a", "mine")
                    delay(aMoment)
                    phone.shownWhenSent shouldBe [setOf("a", "b")]
                }
            }

            test("that is so too if sending works again before fetching does") {
                val phone = phone(clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0)))
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing {
                    phone.edit("a", "mine")
                    delay(80.seconds)
                    phone.goOffline()
                    phone.edit("b", "mine")
                    delay(1.seconds)
                    phone.verdict = done
                    delay(10.seconds)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("that is so too if the queue fails just as the connection is back") {
                val edits = BrokenStore()
                val clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0))
                val phone = phone(clock = clock, edits = edits)
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing { loop ->
                    phone.edit("a", "mine")
                    delay(80.seconds)
                    phone.goOffline()
                    phone.edit("b", "mine")
                    delay(1.seconds)
                    phone.comeBack()
                    edits.isFull = true
                    loop.syncNow() shouldBe done
                    delay(1.seconds)
                    edits.isFull = false
                    val sent = phone.sent.size
                    delay(58.seconds)
                    phone.sent.size shouldBe sent
                    delay(2.seconds)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("a fetch that had already begun when the connection went is not the one that comes first") {
                val phone = phone()
                val gate = CompletableDeferred<Unit>()
                phone.syncing { loop ->
                    phone.server.has(Note("b", 1, "B"))
                    phone.server.beforePageArrives = { request -> if (request == 1) gate.await() else delay(1.seconds) }
                    coroutineScope {
                        val earlier = async { loop.syncNow() }
                        delay(aMoment)
                        phone.verdict = offline
                        phone.edit("a", "mine")
                        delay(aMoment)
                        phone.verdict = done
                        phone.server.has(Note("c", 2, "C"))
                        gate.complete(Unit)
                        earlier.await() shouldBe done
                    }
                    delay(2.seconds)
                    phone.shownWhenSent shouldBe [setOf("a"), setOf("a", "b", "c")]
                }
            }

            test("a fetch that hangs after the connection was gone holds an edit up for 10 seconds at most") {
                val phone = phone()
                phone.syncing {
                    phone.server.has(Note("b", 1, "B"))
                    phone.server.beforeAnswer = { awaitCancellation() }
                    phone.verdict = offline
                    phone.edit("a", "mine")
                    delay(1.seconds)
                    phone.verdict = done
                    delay(8.seconds)
                    phone.sent shouldBe ["a"]
                    delay(1.seconds + aMoment)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("trouble on the server's side is tried again when its wait is over") {
                val phone = phone(clock = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0)))
                phone.verdict = SyncResult.Failure(Trouble)
                phone.syncing {
                    phone.edit("a", "mine")
                    delay(1.seconds)
                    phone.sent.size shouldBe 1
                    phone.verdict = done
                    delay(1.seconds + aMoment)
                    phone.sent.size shouldBe 2
                }
            }

            test("edits are sent even if fetching never works") {
                val phone = phone()
                phone.server.changesAnswer = { offline }
                phone.syncing {
                    phone.edit("a", "mine")
                    delay(aMoment)
                    phone.sent shouldBe ["a"]
                }
            }

            test("while fetching keeps failing, each try is also one for the edits") {
                val phone = phone()
                phone.syncing {
                    phone.goOffline()
                    phone.edit("a", "mine")
                    delay(30.seconds)
                    phone.verdict = done
                    delay(1.minutes)
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("if only sending never gets through, neither is tried over and over") {
                for (reason in [Offline, NoAnswer]) {
                    val phone = phone()
                    phone.verdict = SyncResult.Failure(reason)
                    phone.syncing {
                        phone.edit("a", "mine")
                        delay(10.minutes)
                        phone.sent.size shouldBeGreaterThan 1
                        phone.sent.size shouldBeLessThan 15
                        phone.server.askedWhatChanged.size shouldBeLessThan 15
                    }
                }
            }

            test("trouble with the queue itself doesn't end it") {
                val edits = BrokenStore()
                val phone = phone(edits = edits)
                phone.syncing {
                    edits.isBroken = true
                    phone.edit("a", "mine")
                    delay(1.seconds)
                    edits.isBroken = false
                    delay(1.minutes)
                    phone.sent shouldBe ["a"]
                }
            }

            test("stopped while an edit is on its way, that one is sent again the next time, at no cost") {
                val phone = phone()
                phone.onSend = { awaitCancellation() }
                phone.edit("a", "mine")
                phone.syncing { phone.sent shouldBe ["a"] }
                phone.outbox
                    .waiting()
                    .first()
                    .map { it.failures } shouldBe [0]
                phone.onSend = {}
                phone.syncing {
                    phone.sent shouldBe ["a", "a"]
                    phone.outbox
                        .waiting()
                        .first()
                        .shouldBeEmpty()
                }
            }

            test("stopped, it sends nothing more") {
                val phone = phone()
                phone.syncing {}
                phone.edit("a", "mine")
                delay(60.minutes)
                phone.sent.shouldBeEmpty()
            }
        }

        context("when it doesn't work") {
            test("it tries again by itself, after longer and longer waits, and then stops trying") {
                val phone = phone()
                phone.server.changesAnswer = { offline }
                phone.syncing {
                    val tries = { phone.server.askedWhatChanged.size }
                    tries() shouldBe 1
                    delay(5.seconds)
                    tries() shouldBe 2
                    delay(9.seconds)
                    tries() shouldBe 2
                    delay(1.seconds)
                    tries() shouldBe 3
                    phone.server.changesAnswer = { null }
                    delay(20.seconds)
                    tries() shouldBe 4
                    delay(10.minutes)
                    tries() shouldBe 4
                }
            }

            test("the waits are short again once it has worked") {
                val phone = phone()
                phone.server.changesAnswer = { offline }
                phone.syncing { loop ->
                    delay(60.seconds)
                    phone.server.changesAnswer = { null }
                    loop.syncNow() shouldBe done
                    phone.server.changesAnswer = { offline }
                    loop.syncNow() shouldBe offline
                    val tries = phone.server.askedWhatChanged.size
                    delay(5.seconds + aMoment)
                    phone.server.askedWhatChanged.size shouldBe tries + 1
                }
            }

            test("no wait is longer than the time between two looks") {
                val phone = phone()
                phone.server.changesAnswer = { offline }
                phone.syncing {
                    delay(5.minutes * 60)
                    val tries = phone.server.askedWhatChanged.size
                    delay(15.minutes)
                    (phone.server.askedWhatChanged.size > tries) shouldBe true
                }
            }

            test("a reading that failed is tried again too") {
                val phone = phone()
                phone.server.failsReading = "notes"
                phone.syncing {
                    phone.edit("a", "mine")
                    phone.server.has(Note("a", 1, "theirs"))
                    phone.send()
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "mine")
                    phone.server.failsReading = null
                    delay(5.seconds)
                    phone.shown() shouldBe mapOf("a" to "theirs")
                }
            }

            test("trouble with one domain doesn't hold up the others") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.pullFailures["tags"] = SyncError.NotFound("tags", "t")
                phone.syncing(phone.loop([labels(), phone.notes])) { loop ->
                    loop.syncNow() shouldBe SyncResult.Failure(SyncError.NotFound("tags", "t"))
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("without a connection, the other domains are not even tried") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.pullFailures["tags"] = Offline
                phone.syncing(phone.loop([labels(), phone.notes])) {
                    phone.server.pulled shouldBe ["tags"]
                }
            }

            test("an exception in the app's own code is a failure like any other, and it goes on") {
                val phone = phone()
                phone.server.changesAnswer = { error("something Ann wrote") }
                phone.syncing { loop ->
                    val failure = loop.syncNow().shouldBeInstanceOf<SyncResult.Failure>().failure
                    failure.meaning shouldBe FailureMeaning.SERVER_TROUBLE
                    failure.code shouldBe "IllegalStateException"
                    phone.server.changesAnswer = { null }
                    loop.syncNow() shouldBe done
                }
            }

            test("a request that is cancelled from the other side is one that got no answer, and it goes on") {
                val phone = phone()
                phone.syncing { loop ->
                    phone.server.has(Note("a", 1, "A"))
                    phone.server.beforeAnswer = { throw CancellationException("the session was closed") }
                    val failure = loop.syncNow().shouldBeInstanceOf<SyncResult.Failure>().failure
                    failure.meaning shouldBe FailureMeaning.NO_ANSWER
                    phone.server.beforeAnswer = {}
                    delay(10.seconds)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("the connection's own timeout is a failure like any other, and it goes on") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.beforeAnswer = { request -> if (request == 1) withTimeout(1.seconds) { awaitCancellation() } }
                phone.syncing {
                    delay(10.seconds)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }
        }
    })
