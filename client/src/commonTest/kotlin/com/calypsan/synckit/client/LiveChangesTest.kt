package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.comparables.shouldBeLessThan
import io.kotest.matchers.maps.shouldBeEmpty
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.serialization.KSerializer
import kotlinx.serialization.encoding.Decoder
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

private suspend fun livePhone() = phone().apply { server.isLive = true }

/** How often the phone asked what changed. */
private fun Phone.looks() = server.askedWhatChanged.size

class LiveChangesTest :
    FunSpec({
        // The waits are simulated, so that tests of minutes take no time.
        coroutineTestScope = true

        context("a live change") {
            test("is here at once, without another look at the server") {
                val phone = livePhone()
                phone.syncing {
                    val looks = phone.looks()
                    phone.server.tells(Note("a", 1, "A"))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "A")
                    phone.server.tells(Note("a", 2, deletedAt = 99))
                    delay(aMoment)
                    phone.shown().shouldBeEmpty()
                    phone.looks() shouldBe looks
                }
            }

            test("leaves a row with an unsent edit alone, deletes included") {
                val phone = livePhone()
                phone.syncing {
                    phone.goOffline()
                    phone.edit("a", "mine")
                    phone.edit("b", "mine")
                    phone.server.tells(Note("a", 1, "theirs"))
                    phone.server.tells(Note("b", 2, deletedAt = 99))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "mine", "b" to "mine")
                }
            }

            test("doesn't replace anything newer, deletes included") {
                val phone = livePhone()
                phone.syncing {
                    phone.server.tells(Note("a", 5, "new"))
                    phone.server.tells(Note("a", 4, "old"))
                    phone.server.tells(Note("a", 3, deletedAt = 99))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "new")
                }
            }

            test("waits while a fetch is going on, and doesn't bring back what that found deleted") {
                val phone = livePhone()
                val gate = CompletableDeferred<Unit>()
                phone.syncing { loop ->
                    phone.server.has(Note("a", 2, deletedAt = 99), Note("b", 3, "B"))
                    phone.server.beforePageArrives = { gate.await() }
                    val fetching = launch { phone.askAgain(loop) }
                    delay(aMoment)
                    phone.server.tells(Note("a", 1, "A"))
                    phone.server.tells(Note("c", 4, "C"))
                    delay(aMoment)
                    phone.shown().shouldBeEmpty()
                    gate.complete(Unit)
                    fetching.join()
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("b" to "B", "c" to "C")
                }
            }

            test("that can't be read or used is skipped, and the next look deals with it") {
                val phone = livePhone()
                phone.syncing { loop ->
                    phone.server.tells(SyncFrame("notes", 1, "not even JSON"))
                    phone.server.tells(SyncFrame("unheard of", 2, "{}"))
                    phone.server.tells(SyncFrame(SyncFrame.CONTROL, json = "not even JSON"))
                    phone.server.tells(Note("b", 3, "B"))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("b" to "B")
                    phone.passedOver().shouldBeEmpty()
                    phone.server.hasText("a", 1, "not even JSON")
                    loop.syncNow() shouldBe SyncResult.Success(Unit)
                    phone.passedOver().size shouldBe 1
                }
            }

            test("is not taken for a bad one if reading it is cancelled, and nothing of the rest is kept") {
                val phone = livePhone()
                val cancelling =
                    object : KSerializer<Note> by Note.serializer() {
                        override fun deserialize(decoder: Decoder): Note = throw CancellationException("stopped")
                    }
                val domain = SyncDomain(SyncDomainKey("notes", cancelling), phone.table)
                val frames = [phone.server.frameOf(Note("b", 1, deletedAt = 99)), phone.server.frameOf(Note("a", 2, "A"))]
                phone.table.rows["b"] = Note("b", 0, "B")
                shouldThrow<CancellationException> { phone.client.receive("ann", domain, frames) }
                phone.shown() shouldBe mapOf("b" to "B")
                phone.cursor() shouldBe 0
                phone.passedOver().shouldBeEmpty()
            }

            test("that the app can't save is noted, like one that was fetched") {
                val phone = livePhone()
                phone.table.refuses = setOf("a")
                phone.syncing {
                    phone.server.tells(Note("a", 1, "A"))
                    phone.server.tells(Note("b", 2, "B"))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("b" to "B")
                    phone.passedOver().single().itemId shouldBe "a"
                }
            }

            test("is fetched if the device's own database fails as it comes in") {
                val phone = livePhone()
                phone.syncing {
                    phone.table.isBroken = true
                    phone.server.has(Note("a", 1, "A"))
                    phone.server.tells(Note("a", 1, "A"))
                    delay(1.seconds)
                    phone.table.isBroken = false
                    delay(1.minutes)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("doesn't cut the wait short when looking at the server fails") {
                val phone = livePhone()
                phone.server.changesAnswer = { SyncResult.Failure(Offline) }
                phone.syncing {
                    delay(60.seconds)
                    val looks = phone.looks()
                    for (revision in 1L..9L) {
                        phone.server.tells(Note("a", revision, "$revision"))
                        delay(1.seconds)
                        phone.shown() shouldBe mapOf("a" to "$revision")
                    }
                    phone.looks() shouldBe looks
                }
            }
        }

        context("the connection") {
            test("what changed before the server was listening is fetched after it is") {
                val phone = livePhone()
                val gate = CompletableDeferred<Unit>()
                phone.server.beforeListening = { gate.await() }
                phone.syncing {
                    phone.server.has(Note("a", 1, "A"))
                    gate.complete(Unit)
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("when it goes, it is made again, and what was missed is fetched") {
                val phone = livePhone()
                phone.syncing {
                    delay(5.minutes)
                    phone.server.hangsUp()
                    delay(1.seconds)
                    phone.server.has(Note("a", 1, "A"))
                    delay(4.seconds + aMoment)
                    phone.server.connections shouldBe 2
                    phone.shown() shouldBe mapOf("a" to "A")
                    phone.server.tells(Note("b", 2, "B"))
                    delay(aMoment)
                    phone.shown().keys shouldBe setOf("a", "b")
                }
            }

            test("one that is cancelled from the other side is made again too") {
                val phone = livePhone()
                phone.syncing {
                    phone.server.hangsUp(CancellationException("the session was closed"))
                    delay(5.seconds + aMoment)
                    phone.server.connections shouldBe 2
                    phone.server.tells(Note("a", 1, "A"))
                    delay(aMoment)
                    phone.shown() shouldBe mapOf("a" to "A")
                }
            }

            test("when it can't be made, it is tried after longer and longer waits, and the rest goes on") {
                val phone = livePhone()
                phone.server.has(Note("a", 1, "A"))
                phone.server.beforeListening = { error("no such address") }
                phone.syncing {
                    phone.shown() shouldBe mapOf("a" to "A")
                    phone.server.connections shouldBe 1
                    delay(5.seconds)
                    phone.server.connections shouldBe 2
                    delay(9.seconds)
                    phone.server.connections shouldBe 2
                    delay(1.seconds)
                    phone.server.connections shouldBe 3
                    delay(10.minutes)
                    phone.server.connections shouldBeLessThan 10
                }
            }

            test("however long it couldn't be made, it is tried every 15 minutes") {
                val phone = livePhone()
                phone.server.beforeListening = { error("no such address") }
                phone.syncing {
                    delay(5.minutes * 60)
                    val connections = phone.server.connections
                    delay(15.minutes)
                    phone.server.connections shouldBe connections + 1
                }
            }

            test("it is made at once when a look at the server works again") {
                val phone = livePhone()
                phone.syncing { loop ->
                    phone.goOffline()
                    phone.server.beforeListening = { error("no connection") }
                    phone.server.hangsUp()
                    delay(3.minutes)
                    phone.comeBack()
                    phone.server.beforeListening = {}
                    val connections = phone.server.connections
                    loop.syncNow()
                    delay(aMoment)
                    phone.server.connections shouldBe connections + 1
                }
            }

            test("it is made at once when the app asks for a look, though none has failed") {
                val phone = phone()
                phone.server.isLive = true
                phone.syncing { loop ->
                    // Each was short, so the waits have become long.
                    for (wait in [5.seconds, 10.seconds, 20.seconds]) {
                        phone.server.hangsUp()
                        delay(wait + aMoment)
                    }
                    phone.server.hangsUp()
                    delay(1.seconds)
                    phone.server.connections shouldBe 4
                    val _ = loop.syncNow()
                    delay(aMoment)
                    phone.server.connections shouldBe 5
                }
            }

            test("it is made at once when the app asked for a look just before the end was noticed") {
                val phone = phone()
                phone.server.isLive = true
                phone.syncing { loop ->
                    val _ = loop.syncNow()
                    phone.server.hangsUp()
                    delay(aMoment)
                    phone.server.connections shouldBe 2
                    phone.server.hangsUp()
                    delay(aMoment)
                    phone.server.connections shouldBe 2
                }
            }

            test("one that goes again and again isn't made over and over") {
                val phone = livePhone()
                phone.syncing {
                    val hangingUp =
                        launch {
                            while (true) {
                                phone.server.hangsUp()
                                delay(aMoment)
                            }
                        }
                    delay(10.minutes)
                    phone.server.connections shouldBeGreaterThan 2
                    phone.server.connections shouldBeLessThan 10
                    phone.looks() shouldBeLessThan 25
                    hangingUp.cancelAndJoin()
                }
            }

            test("the waits are short again after one that lasted") {
                val phone = livePhone()
                phone.server.beforeListening = { error("no such address") }
                phone.syncing {
                    delay(2.minutes)
                    phone.server.beforeListening = {}
                    delay(5.minutes)
                    val connections = phone.server.connections
                    phone.server.hangsUp()
                    delay(5.seconds + aMoment)
                    phone.server.connections shouldBe connections + 1
                }
            }

            test("stopped, it is closed, and what had arrived is not used for the next person") {
                val phone = livePhone()
                val gate = CompletableDeferred<Unit>()
                val loop = phone.loop()
                phone.server.has(Note("z", 1, "Z"))
                phone.server.beforePageArrives = { gate.await() }
                phone.syncing(loop) {
                    phone.server.tells(Note("a", 2, "A"))
                    delay(aMoment)
                }
                gate.complete(Unit)
                phone.server.isLive = false
                phone.syncing(loop) { phone.shown() shouldBe mapOf("z" to "Z") }
            }
        }

        context("messages that aren't about a row") {
            test("that the device has missed something, or much has changed, is reason to look") {
                for (message in [SyncControl.DataChanged, SyncControl.CursorStale(1)]) {
                    val phone = livePhone()
                    phone.syncing {
                        phone.server.has(Note("a", 1, "A"))
                        phone.server.tells(control(message))
                        delay(aMoment)
                        phone.shown() shouldBe mapOf("a" to "A")
                    }
                }
            }

            test("that it is alive, or something of the app's own, is not") {
                val phone = livePhone()
                phone.syncing {
                    val looks = phone.looks()
                    phone.server.tells(control(SyncControl.Heartbeat))
                    phone.server.tells(control(SyncControl.AppMessage("hello")))
                    delay(aMoment)
                    phone.looks() shouldBe looks
                }
            }
        }

        test("more than can wait is dropped and fetched") {
            val phone = livePhone()
            val gate = CompletableDeferred<Unit>()
            phone.syncing { loop ->
                phone.server.has(Note("a", 1, "A"))
                phone.server.beforePageArrives = { gate.await() }
                val fetching = launch { phone.askAgain(loop) }
                delay(aMoment)
                // The page on its way doesn't have this one, and it is the first to be dropped.
                phone.server.has(Note("b", 2, "B"))
                phone.server.tells(Note("b", 2, "B"))
                for (revision in 3L..1_100L) phone.server.tells(Note("a", revision, "$revision"))
                phone.server.has(Note("a", 1_100, "1100"))
                delay(aMoment)
                gate.complete(Unit)
                fetching.join()
                delay(aMoment)
                phone.shown() shouldBe mapOf("a" to "1100", "b" to "B")
            }
        }
    })

/** Asks for a pass and waits for it. */
private suspend fun Phone.askAgain(loop: SyncLoop) {
    val _ = loop.syncNow()
}
