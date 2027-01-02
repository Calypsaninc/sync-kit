package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import io.kotest.core.spec.style.FunSpec
import io.kotest.core.test.TestScope
import io.kotest.core.test.testCoroutineScheduler
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.maps.shouldBeEmpty
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Instant
import kotlin.time.asClock

private val done = SyncResult.Success(Unit)

private val a = Note("a", 1, "A")
private val b = Note("b", 2, "B")
private val c = Note("c", 3, "C")

/** A phone that has what its server has: a, b and c. */
private suspend fun TestScope.syncedPhone(clock: Clock = clock()) =
    phone(clock = clock).apply {
        server.history = "first"
        server.has(a, b, c)
        syncing { it.syncNow() shouldBe done }
        server.asked.clear()
    }

private fun TestScope.clock() = testCoroutineScheduler.timeSource.asClock(Instant.fromEpochMilliseconds(0))

/** How often the phone began to read from the beginning. */
private fun Phone.startsOver() = server.asked.count { it == 0L }

class StartingOverTest :
    FunSpec({
        // The waits are simulated, so that tests of days take no time.
        coroutineTestScope = true

        context("when the server was restored from a backup") {
            test("the phone follows it: what came after the backup goes, and older versions replace newer ones") {
                val phone = syncedPhone()
                phone.server.has(Note("a", 4, "A, changed"), Note("d", 5, "D"))
                phone.syncing {}
                phone.server.isRestoredTo(a, b)
                phone.syncing { it.syncNow() shouldBe done }
                phone.shown() shouldBe mapOf("a" to "A", "b" to "B")
                phone.table.rows["a"] shouldBe a
                phone.cursor() shouldBe 2
            }

            test("it is noticed although the server has already given out more revisions than the phone knew") {
                val phone = syncedPhone()
                phone.server.isRestoredTo(a, Note("x", 2, "X"), Note("y", 3, "Y"), Note("z", 4, "Z"))
                phone.syncing {}
                phone.shown() shouldBe mapOf("a" to "A", "x" to "X", "y" to "Y", "z" to "Z")
            }

            test("it happens once") {
                val phone = syncedPhone()
                phone.server.isRestoredTo(a)
                phone.syncing {
                    delay(1.hours)
                    phone.startsOver() shouldBe 1
                }
            }

            test("an unsent edit stays and is sent, and then what the server made of it is here") {
                val phone = syncedPhone()
                phone.edit("c", "mine")
                phone.edit("new", "made here", EditKind.CREATE)
                phone.server.isRestoredTo(a)
                phone.onSend = {
                    // A lower revision than the phone had: the server counts from the backup again.
                    phone.server.has(Note("c", 2, "mine, tidied"), Note("new", 4, "made here"))
                }
                phone.syncing {
                    phone.shownWhenSent shouldBe List(2) { setOf("a", "c", "new") }
                    phone.table.rows["c"] shouldBe Note("c", 2, "mine, tidied")
                    phone.shown() shouldBe mapOf("a" to "A", "c" to "mine, tidied", "new" to "made here")
                }
            }

            test("if it is cut short everything stays to be seen, and the app starts over when it runs again") {
                val phone = syncedPhone()
                phone.server.isRestoredTo(Note("a", 1, "A"), Note("x", 2, "X"), Note("y", 3, "Y"))
                phone.server.answer = { since -> if (since > 0) SyncResult.Failure(Offline) else null }
                phone.syncing { it.syncNow() shouldBe SyncResult.Failure(Offline) }
                phone.shown().keys shouldBe setOf("a", "b", "c", "x")
                phone.server.answer = { null }
                phone.syncing {}
                phone.shown().keys shouldBe setOf("a", "x", "y")
            }

            test("changes that came live before the first row did count too") {
                val phone = phone(clock = clock())
                phone.server.history = "first"
                phone.server.isLive = true
                phone.syncing {
                    phone.server.tells(Note("a", 1, "A"))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
                phone.server.isRestoredTo()
                phone.syncing {}
                phone.shown().shouldBeEmpty()
            }

            test("a live change from before it that was still waiting doesn't come back") {
                val phone = syncedPhone()
                val gate = CompletableDeferred<Unit>()
                phone.server.isLive = true
                phone.server.beforeReadArrives = { gate.await() }
                phone.syncing { loop ->
                    // While the phone reads this again, everything else waits.
                    phone.edit("b", "B")
                    delay(aMoment)
                    phone.server.tells(Note("a", 4, "A, changed"))
                    val syncing = launch { loop.syncNow() shouldBe done }
                    delay(aMoment)
                    phone.server.isRestoredTo(a, b, c)
                    gate.complete(Unit)
                    syncing.join()
                    delay(aMoment)
                    phone.table.rows["a"] shouldBe a
                }
            }

            test("a server that stops giving its history's name doesn't count as restored, until it gives another") {
                val phone = syncedPhone()
                phone.server.history = null
                phone.syncing {}
                phone.server.history = "first"
                phone.syncing {}
                phone.startsOver() shouldBe 0
                phone.server.history = "second"
                phone.syncing {}
                phone.startsOver() shouldBe 1
            }

            test("the first name ever given is one too, because nobody knows what came before") {
                val phone = phone(clock = clock())
                phone.server.has(a, b)
                phone.syncing {}
                phone.server.isRestoredTo(a, history = "first")
                phone.syncing {}
                phone.shown() shouldBe mapOf("a" to "A")
            }

            test("a domain the server doesn't have is no trouble") {
                val phone = syncedPhone()
                phone.server.isRestoredTo(a)
                phone.server.pullFailures["notes"] = SyncError.UnknownDomain("notes")
                phone.syncing { it.syncNow() shouldBe done }
                phone.shown().keys shouldBe setOf("a", "b", "c")
            }
        }

        context("after being away longer than the server remembers deletes") {
            test("the phone reads everything again, and what was deleted goes") {
                val phone = syncedPhone()
                phone.server.forgets("b")
                phone.server.forgottenUpTo = 4
                phone.server.has(Note("d", 5, "D"))
                phone.syncing { it.syncNow() shouldBe done }
                phone.shown().keys shouldBe setOf("a", "c", "d")
            }

            test("that is done once, also if nothing that is left is as new as the last forgotten delete") {
                val phone = syncedPhone()
                phone.server.forgets("c")
                phone.server.forgottenUpTo = 9
                phone.syncing { delay(1.hours) }
                phone.shown().keys shouldBe setOf("a", "b")
                phone.startsOver() shouldBe 1
                phone.server.forgottenUpTo = 10
                phone.syncing { delay(1.hours) }
                phone.startsOver() shouldBe 2
            }

            test("a phone that had come as far as the last forgotten delete just goes on") {
                val phone = syncedPhone()
                phone.server.forgottenUpTo = 3
                phone.server.has(Note("d", 4, "D"))
                phone.syncing {}
                phone.server.asked shouldBe [3]
            }

            test("a first sync is not made to start over, not even one that was cut short") {
                val phone = phone(clock = clock())
                phone.server.history = "first"
                phone.server.forgottenUpTo = 9
                phone.server.has(a, b, c)
                phone.server.answer = { since -> if (since > 0) SyncResult.Failure(Offline) else null }
                phone.syncing {}
                phone.server.answer = { null }
                phone.syncing {}
                phone.server.asked shouldBe [0, 2, 2]
                phone.shown().keys shouldBe setOf("a", "b", "c")
            }
        }

        context("the daily comparison") {
            test("finds what went missing here and what should have gone, and puts it right") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows.remove("a")
                phone.server.forgets("b")
                phone.syncing {
                    delay(23.hours)
                    phone.shown().keys shouldBe setOf("b", "c")
                    delay(2.hours)
                    phone.shown().keys shouldBe setOf("a", "c")
                }
            }

            test("is made once a day, and nothing is read if both have the same") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.has(Note("b", 4, deletedAt = 99))
                phone.syncing {
                    delay(3.days + 2.hours)
                    phone.server.compared shouldBe List(3) { mapOf("notes" to 4L) }
                    phone.startsOver() shouldBe 0
                }
            }

            test("after something was put right, the next is a day later") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows.remove("a")
                phone.syncing {
                    delay(1.days + 12.hours)
                    phone.server.compared.size shouldBe 1
                    phone.startsOver() shouldBe 1
                }
            }

            test("a change made meanwhile is not taken for a difference") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.beforeComparing = {
                    phone.server.has(Note("a", 4, "A, changed"))
                    phone.server.beforeComparing = {}
                }
                phone.syncing {
                    delay(1.days + 1.hours)
                    phone.shown()["a"] shouldBe "A, changed"
                    phone.startsOver() shouldBe 0
                    phone.server.compared.size shouldBe 2
                }
            }

            test("waits while there is an unsent edit") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.verdict = SyncResult.Failure(Offline)
                phone.edit("a", "mine")
                phone.syncing {
                    delay(2.days)
                    phone.server.compared.shouldBeEmpty()
                    phone.verdict = done
                    delay(1.hours)
                    phone.server.compared.size shouldBe 1
                }
            }

            test("waits while a row can't be read, and goes on once the server no longer has it") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.hasText("d", 4, """{"id":"d","revision":"?"}""")
                phone.syncing {
                    delay(2.days)
                    phone.server.compared.shouldBeEmpty()
                }
                phone.server.forgets("d")
                phone.readAll() shouldBe done
                phone.passedOver().shouldBeEmpty()
                phone.syncing {
                    delay(1.days + 1.hours)
                    phone.server.compared.size shouldBe 1
                }
            }

            test("doesn't count a new item that the server refused") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.edit("new", "made here", EditKind.CREATE)
                phone.verdict = SyncResult.Failure(SyncError.NotFound("notes", "new"))
                phone.syncing {
                    delay(1.days + 1.hours)
                    phone.server.compared.size shouldBe 1
                    phone.startsOver() shouldBe 0
                    phone.shown().keys shouldBe setOf("a", "b", "c", "new")
                }
            }

            test("finds a row that is newer than anything the server has") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows["x"] = Note("x", 9, "from nowhere")
                phone.syncing { delay(1.days + 1.hours) }
                phone.shown().keys shouldBe setOf("a", "b", "c")
            }

            test("is tried at the next look if it fails, and that is no failure to sync") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.beforeComparing = { error("no such address") }
                phone.syncing { loop ->
                    delay(1.days)
                    loop.syncNow() shouldBe done
                    val tries = phone.server.compared.size
                    delay(15.minutes)
                    phone.server.compared.size shouldBe tries + 1
                }
            }

            test("if what is different can't be read again, syncing has failed and is tried again soon") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows.remove("a")
                phone.syncing { loop ->
                    delay(1.days - 1.minutes)
                    phone.server.answer = { since -> SyncResult.Failure(Offline).takeIf { since == 0L } }
                    delay(2.minutes)
                    loop.syncNow() shouldBe SyncResult.Failure(Offline)
                    phone.server.answer = { null }
                    delay(3.minutes)
                    phone.shown().keys shouldBe setOf("a", "b", "c")
                }
            }

            test("what it began to put right is finished later, also if a row couldn't be saved on the way") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows.remove("c")
                phone.table.refuses = setOf("a")
                phone.server.answer = { since -> SyncResult.Failure(Offline).takeIf { since == 2L } }
                phone.syncing { delay(1.days + 1.minutes) }
                phone.passedOver().single().itemId shouldBe "a"
                phone.shown().keys shouldBe setOf("a", "b")
                phone.server.answer = { null }
                phone.syncing {
                    phone.shown().keys shouldBe setOf("a", "b", "c")
                    phone.server.asked.clear()
                    delay(1.hours)
                    phone.startsOver() shouldBe 0
                }
            }

            test("what it was putting right when the app was stopped is finished later") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.table.rows.remove("c")
                // The first page is the only one that is asked for from the beginning.
                phone.server.beforePageArrives = { if (phone.startsOver() > 0) awaitCancellation() }
                phone.syncing { delay(1.days + 1.minutes) }
                phone.startsOver() shouldBe 1
                phone.shown().keys shouldBe setOf("a", "b")
                phone.server.beforePageArrives = {}
                phone.server.asked.clear()
                phone.syncing {
                    phone.shown().keys shouldBe setOf("a", "b", "c")
                    delay(1.hours)
                    phone.startsOver() shouldBe 1
                }
            }

            test("is not tried once the server is out of reach, whatever went wrong before that") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.pullFailures["tags"] = SyncError.NotFound("tags", "t1")
                phone.server.pullFailures["labels"] = Offline
                val others =
                    ["tags", "labels"].map { SyncDomain(SyncDomainKey(it, Note.serializer()), MemoryTable<Note>()) }
                phone.syncing(phone.loop([phone.notes] + others)) {
                    delay(1.days + 1.hours)
                    phone.server.compared.shouldBeEmpty()
                }
            }

            test("is made although there is trouble with another domain, which is still reported") {
                val phone = syncedPhone()
                val trouble = SyncError.NotFound("tags", "t1")
                val tags = SyncDomain(SyncDomainKey("tags", Note.serializer()), MemoryTable())
                phone.server.isComparable = true
                phone.server.pullFailures["tags"] = trouble
                phone.table.rows.remove("a")
                phone.syncing(phone.loop([tags, phone.notes])) { loop ->
                    delay(1.days + 1.hours)
                    phone.shown().keys shouldBe setOf("a", "b", "c")
                    loop.syncNow() shouldBe SyncResult.Failure(trouble)
                }
            }

            test("finds a restored server that has no name for its history") {
                val phone = syncedPhone()
                phone.server.isComparable = true
                phone.server.isRestoredTo(a, history = null)
                phone.syncing { delay(1.days + 1.hours) }
                phone.shown() shouldBe mapOf("a" to "A")
                phone.cursor() shouldBe 1
            }

            test("is not put off when the phone's clock was wrong") {
                val years =
                    object : Clock {
                        var ahead = 800.days
                        val real = clock()

                        override fun now() = real.now() + ahead
                    }
                val phone = syncedPhone(clock = years)
                phone.server.isComparable = true
                years.ahead = 0.days
                phone.syncing {}
                phone.server.compared.size shouldBe 1
            }
        }
    })
