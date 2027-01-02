package com.calypsan.synckit.server

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private suspend fun Editing.forget() = edits.forgetDeleted([notes, tags])

/** What a device that has nothing yet is told. */
private suspend fun Editing.changes(owner: String = "ann"): Changes = answers.changes(owner, mapOf("notes" to 0L, "tags" to 0L))

class ForgettingTest :
    FunSpec({
        context("a deleted row") {
            test("is forgotten after 90 days, and devices are told up to where") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                server.time += 90.days
                server.forget()
                server.note()?.revision shouldBe 2
                server.changes() shouldBe Changes(setOf("notes"))
                server.time += 1.milliseconds
                server.forget()
                server.note() shouldBe null
                server.changes() shouldBe Changes(emptySet(), forgottenUpTo = mapOf("notes" to 2L))
            }

            test("can be kept for another time") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                server.time += 8.days
                server.edits.forgetDeleted([server.notes], after = 7.days)
                server.note() shouldBe null
            }

            test("is only news to its owner, and for its own domain") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                val _ = server.write("e3", "hers", owner = "bea")
                server.time += 91.days
                server.forget()
                server.note("bea")?.text shouldBe "hers"
                server.changes("bea") shouldBe Changes(setOf("notes"))
                server.answers.changes("ann", mapOf("tags" to 0L)) shouldBe Changes(emptySet())
                val _ = server.delete("e4", owner = "bea")
                server.time += 91.days
                server.forget()
                server.changes("bea").forgottenUpTo shouldBe mapOf("notes" to 4L)
                server.changes("ann").forgottenUpTo shouldBe mapOf("notes" to 2L)
            }

            test("with a lower number than one forgotten before doesn't lower what devices are told") {
                val server = Editing()
                val add: suspend (String) -> Unit = { id ->
                    val _ = server.edits.change("ann", "add $id", server.notes, id) { SyncResult.Success(Note(id)) }
                }
                add("early")
                add("late")
                // A clock that was put back: the second delete looks older than the first.
                server.time += 50.days
                val _ = server.edits.delete("ann", "d1", server.notes, "early")
                server.time -= 50.days
                val _ = server.edits.delete("ann", "d2", server.notes, "late")
                server.time += 91.days
                server.forget()
                server.changes().forgottenUpTo shouldBe mapOf("notes" to 4L)
                server.time += 50.days
                server.forget()
                server.noteRows.rows shouldBe emptyMap()
                server.changes().forgottenUpTo shouldBe mapOf("notes" to 4L)
            }

            test("stays if forgetting breaks off, and devices are told nothing") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                server.time += 91.days
                server.noteRows.saveTrouble = IllegalStateException("the disk is full")
                shouldThrow<IllegalStateException> { server.forget() }
                server.note()?.revision shouldBe 2
                server.changes() shouldBe Changes(setOf("notes"))
            }
        }

        test("an accepted edit is remembered just as long") {
            val server = Editing()
            val _ = server.write("e1", "A")
            val _ = server.write("e2", "B")
            server.time += 90.days
            server.forget()
            val _ = server.write("e1", "A")
            server.note()?.text shouldBe "B"
            server.time += 1.milliseconds
            server.forget()
            val _ = server.write("e1", "A")
            server.note()?.text shouldBe "A"
        }

        test("forgetting waits for its turn") {
            val server = Editing()
            coroutineScope {
                launch { val _ = server.write("e1", "A") }
                launch { server.forget() }
                launch { server.edits.startNewHistory("second") }
            }
            server.note() shouldBe Note("n", 1, "A")
        }

        context("the history") {
            test("has no name at first, and then the one it was last given") {
                val server = Editing()
                server.changes().history shouldBe null
                server.edits.startNewHistory("second")
                server.edits.startNewHistory("third")
                server.changes().history shouldBe "third"
            }

            test("is not begun under the name it has, because devices would not notice") {
                val server = Editing()
                server.edits.startNewHistory("second")
                shouldThrow<IllegalArgumentException> { server.edits.startNewHistory("second") }
            }

            test("when a new one begins, everybody who is connected is asked to look") {
                val server = Editing()
                everybodyIsAskedToLook(server) { server.edits.startNewHistory("second") }
            }

            test("when a new one may have begun although something went wrong, everybody is asked to look too") {
                val server = Editing()
                everybodyIsAskedToLook(server) {
                    server.store.onSaved = { error("no answer") }
                    shouldThrow<IllegalStateException> { server.edits.startNewHistory("second") }
                }
                server.changes().history shouldBe "second"
            }

            test("when a new one may have begun although it was stopped, everybody is asked to look too") {
                val server = Editing()
                everybodyIsAskedToLook(server) {
                    coroutineScope {
                        val saved = CompletableDeferred<Unit>()
                        server.store.onSaved = {
                            val _ = saved.complete(Unit)
                            awaitCancellation()
                        }
                        val stopped = async { server.edits.startNewHistory("second") }
                        saved.await()
                        stopped.cancel()
                        shouldThrow<CancellationException> { stopped.await() }
                    }
                }
                server.changes().history shouldBe "second"
            }
        }
    })

/** Checks that [block] has two connected people look at the server. */
private suspend fun everybodyIsAskedToLook(
    server: Editing,
    block: suspend () -> Unit,
) = coroutineScope {
    val begun = List(2) { CompletableDeferred<Unit>() }
    val heard =
        ["ann", "bea"].zip(begun).map { [owner, signal] ->
            async {
                server.live
                    .listen(owner)
                    .onEach { val _ = signal.complete(Unit) }
                    .take(2)
                    .toList()
            }
        }
    begun.forEach { it.await() }
    block()
    withTimeout(5.seconds) { heard.forEach { it.await().last().message() shouldBe SyncControl.DataChanged } }
}

private fun SyncFrame.message(): SyncControl = Json.decodeFromString(SyncControl.serializer(), json)
