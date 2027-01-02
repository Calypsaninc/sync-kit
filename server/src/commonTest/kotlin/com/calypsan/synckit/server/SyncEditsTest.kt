package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlin.time.Clock
import kotlin.time.Instant

private val ACCEPTED = SyncResult.Success(Unit)
private val TOO_LATE = SyncResult.Failure(SyncError.Deleted("notes", "n"))
private val NOT_THERE = SyncResult.Failure(SyncError.NotFound("notes", "n"))

private const val NOW = 1_000L

/** A server that starts with nothing. */
private class Editing {
    val noteRows = MemoryTable()
    private val tagRows = MemoryTable()
    val notes = ServedDomain(SyncDomainKey("notes", Note.serializer()), noteRows)
    val tags = ServedDomain(SyncDomainKey("tags", Note.serializer()), tagRows)
    val store = MemoryStore([noteRows, tagRows])
    val edits =
        SyncEdits(
            store,
            object : Clock {
                override fun now() = Instant.fromEpochMilliseconds(NOW)
            },
        )

    /** Gives note "n" this [text], whether it is there or not. */
    suspend fun write(
        editId: String,
        text: String,
        owner: String = "ann",
    ) = edits.change(owner, editId, notes, "n") { SyncResult.Success(Note("n", text = text)) }

    /** Gives note "n" this [text] if it is there. */
    suspend fun rewrite(
        editId: String,
        text: String,
        owner: String = "ann",
    ) = edits.change(owner, editId, notes, "n") { current ->
        if (current == null) NOT_THERE else SyncResult.Success(current.copy(text = text))
    }

    suspend fun delete(
        editId: String,
        owner: String = "ann",
    ) = edits.delete(owner, editId, notes, "n")

    fun note(owner: String = "ann"): Note? = noteRows.rows[owner to "n"]
}

class SyncEditsTest :
    FunSpec({
        context("an edit") {
            test("is saved under the next number, one counter for everybody and every domain") {
                val server = Editing()
                server.write("e1", "A") shouldBe ACCEPTED
                server.edits.change("bea", "e2", server.tags, "t") { SyncResult.Success(Note("t")) } shouldBe ACCEPTED
                server.rewrite("e3", "B") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 3, "B")
                server.tags.table.read("bea", ["t"]) shouldBe [Note("t", 2)]
            }

            test("that comes again is accepted and changes nothing, not even what is newer") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.write("e2", "B")
                server.write("e1", "A") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 2, "B")
                server.store.revision shouldBe 2
            }

            test("that comes again after its item was deleted is still accepted") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                server.write("e1", "A") shouldBe ACCEPTED
                server.note()?.deletedAt shouldBe NOW
            }

            test("is not taken for somebody else's with the same id") {
                val server = Editing()
                val _ = server.write("e1", "A")
                server.write("e1", "B", owner = "bea") shouldBe ACCEPTED
                server.note("bea") shouldBe Note("n", 2, "B")
            }

            test("that changes nothing gets no number, and is remembered all the same") {
                val server = Editing()
                val _ = server.write("e1", "A")
                server.write("e2", "A") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 1, "A")
                server.store.revision shouldBe 1
                val _ = server.write("e3", "B")
                val _ = server.write("e2", "A")
                server.note() shouldBe Note("n", 2, "B")
            }

            test("the app refuses leaves nothing behind, and is judged afresh when it comes again") {
                val server = Editing()
                server.rewrite("e1", "B") shouldBe NOT_THERE
                server.store.revision shouldBe 0
                val _ = server.write("e2", "A")
                server.rewrite("e1", "B") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 2, "B")
            }
        }

        context("somebody else's item") {
            test("is one that isn't there, and stays as it is") {
                val server = Editing()
                val _ = server.write("e1", "hers", owner = "bea")
                server.rewrite("e2", "mine") shouldBe NOT_THERE
                server.delete("e3") shouldBe ACCEPTED
                server.write("e4", "mine") shouldBe ACCEPTED
                server.note("bea") shouldBe Note("n", 1, "hers")
                server.note("ann") shouldBe Note("n", 2, "mine")
            }
        }

        context("a delete") {
            test("gets a number too, so that every device hears of it") {
                val server = Editing()
                val _ = server.write("e1", "A")
                server.delete("e2") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 2, deletedAt = NOW)
            }

            test("is final: a later edit is refused, and the app isn't even asked") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val _ = server.delete("e2")
                server.edits.change("ann", "e3", server.notes, "n") { error("The app was asked") } shouldBe TOO_LATE
                server.note() shouldBe Note("n", 2, deletedAt = NOW)
                server.store.revision shouldBe 2
            }

            test("of what is gone already, or was never there, is accepted and changes nothing") {
                val server = Editing()
                server.delete("e1") shouldBe ACCEPTED
                server.note() shouldBe null
                val _ = server.write("e2", "A")
                val _ = server.delete("e3")
                server.delete("e4") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 2, deletedAt = NOW)
                server.store.revision shouldBe 2
            }

            test("that comes again doesn't delete what was made since") {
                val server = Editing()
                val _ = server.delete("e1")
                val _ = server.write("e2", "A")
                server.delete("e1") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 1, "A")
            }
        }

        context("when something goes wrong") {
            test("while saving, nothing of the edit remains and it can come again") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val trouble = IllegalStateException("the disk is full")
                server.noteRows.saveTrouble = trouble
                shouldThrow<IllegalStateException> { server.write("e2", "B") } shouldBe trouble
                server.noteRows.saveTrouble = null
                server.note() shouldBe Note("n", 1, "A")
                server.store.revision shouldBe 1
                server.write("e2", "B") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 2, "B")
            }

            test("a row with another id than the edit is about is never saved") {
                val server = Editing()
                shouldThrow<IllegalStateException> {
                    server.edits.change("ann", "e1", server.notes, "n") { SyncResult.Success(Note("other")) }
                }
                server.noteRows.rows shouldBe emptyMap()
            }

            test("a table that doesn't put the number on its rows is found out at once") {
                val server = Editing()
                val careless =
                    object : SourceTable<Note> by server.noteRows {
                        override fun stamped(
                            row: Note,
                            revision: Long,
                            deletedAt: Long?,
                        ) = row
                    }
                val notes = ServedDomain(server.notes.key, careless)
                shouldThrow<IllegalStateException> {
                    server.edits.change("ann", "e1", notes, "n") { SyncResult.Success(Note("n")) }
                }
                server.noteRows.rows shouldBe emptyMap()
            }

            test("a table that doesn't mark a row as deleted is found out at once") {
                val server = Editing()
                val _ = server.write("e1", "A")
                val careless =
                    object : SourceTable<Note> by server.noteRows {
                        override fun stamped(
                            row: Note,
                            revision: Long,
                            deletedAt: Long?,
                        ) = row.copy(revision = revision)
                    }
                val notes = ServedDomain(server.notes.key, careless)
                shouldThrow<IllegalStateException> { server.edits.delete("ann", "e2", notes, "n") }
                server.note() shouldBe Note("n", 1, "A")
            }
        }

        test("being cancelled is never an answer, neither while the app is asked nor while saving") {
            val server = Editing()
            val stopped = CancellationException("stopped")
            shouldThrow<CancellationException> {
                server.edits.change("ann", "e1", server.notes, "n") { throw stopped }
            } shouldBe stopped
            server.noteRows.saveTrouble = stopped
            shouldThrow<CancellationException> { server.write("e1", "A") } shouldBe stopped
            server.noteRows.saveTrouble = null
            server.note() shouldBe null
            server.write("e1", "A") shouldBe ACCEPTED
            server.note() shouldBe Note("n", 1, "A")
        }

        context("edits at the same time") {
            test("take turns: the second begins when the first is saved") {
                val server = Editing()
                val begun = CompletableDeferred<Unit>()
                val mayGoOn = CompletableDeferred<Unit>()
                coroutineScope {
                    launch {
                        val _ =
                            server.edits.change("ann", "e1", server.notes, "n") {
                                val _ = begun.complete(Unit)
                                mayGoOn.await()
                                SyncResult.Success(Note("n", text = "A"))
                            }
                    }
                    begun.await()
                    launch { val _ = server.write("e2", "hers", owner = "bea") }
                    launch { val _ = server.delete("e3") }
                    val _ = mayGoOn.complete(Unit)
                }
                server.note("bea") shouldBe Note("n", 2, "hers")
                server.note() shouldBe Note("n", 3, deletedAt = NOW)
            }

            test("count once if they are the same") {
                val server = Editing()
                coroutineScope { repeat(3) { launch { server.write("e1", "A") shouldBe ACCEPTED } } }
                server.note() shouldBe Note("n", 1, "A")
                server.store.revision shouldBe 1
            }

            test("don't wait for one that was cancelled, which leaves nothing behind") {
                val server = Editing()
                val begun = CompletableDeferred<Unit>()
                coroutineScope {
                    val stopped =
                        launch {
                            val _ =
                                server.edits.change("ann", "e1", server.notes, "n") {
                                    val _ = begun.complete(Unit)
                                    awaitCancellation()
                                }
                        }
                    begun.await()
                    stopped.cancelAndJoin()
                }
                server.write("e1", "A") shouldBe ACCEPTED
                server.note() shouldBe Note("n", 1, "A")
            }
        }
    })
