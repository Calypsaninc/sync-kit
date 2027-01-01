package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

private val done = SyncResult.Success(Unit)

private val offline = SyncResult.Failure(Offline)

/** Long enough for everything that is due now, and for nothing that waits. */
private val aMoment = 1.milliseconds

/** A second kind of thing in the app. The server answers for it with the same rows. */
private fun labels() = SyncDomain(SyncDomainKey("tags", Note.serializer()), MemoryTable())

/** Runs [block] while the phone syncs, and stops it afterwards. */
private suspend fun Phone.syncing(
    loop: SyncLoop = loop(),
    block: suspend (SyncLoop) -> Unit,
) = coroutineScope {
    val running = launch { loop.run("ann") }
    delay(aMoment)
    block(loop)
    running.cancelAndJoin()
}

private fun Phone.loop(domains: List<SyncDomain<*>> = [notes]) = SyncLoop(client, outbox, domains)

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
                phone.server.changesAnswer = { SyncResult.Success(setOf("tags")) }
                phone.syncing(phone.loop([phone.notes, labels()])) { phone.server.pulled shouldBe ["tags"] }
            }

            test("the server is told how far the device is") {
                val phone = phone()
                phone.store.saveCursor("ann", "notes", 7)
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
                val client = SyncClient(older, phone.store, phone.outbox, Json, appVersion = "1.0")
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
