package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.maps.shouldBeEmpty
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.serialization.KSerializer
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.Json
import kotlin.time.Duration.Companion.seconds

private val done = SyncResult.Success(Unit)

private val refused = SyncResult.Failure(SyncError.NotFound("notes", "n1"))

/** A row whose id can be read, and nothing else. */
private fun unreadable(id: String) = """{"id":"$id","revision":"not a number"}"""

private const val GIBBERISH = "not even JSON"

class SyncClientTest :
    FunSpec({
        // A client that never gets where a test waits for it fails that test, instead of hanging the run.
        timeout = 30.seconds.inWholeMilliseconds

        context("catching up") {
            test("every page is saved, and the next time only what is newer is asked for") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"))
                phone.catchUp() shouldBe done
                phone.shown() shouldBe mapOf("a" to "A", "b" to "B", "c" to "C")
                phone.cursor() shouldBe 3
                phone.server.has(Note("a", 4, "A2"))
                phone.catchUp() shouldBe done
                phone.shown()["a"] shouldBe "A2"
                phone.server.asked shouldBe [0, 2, 3]
            }

            test("with nothing new, nothing changes") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.catchUp() shouldBe done
                phone.catchUp() shouldBe done
                phone.cursor() shouldBe 1
                phone.shown() shouldBe mapOf("a" to "A")
            }

            test("a deleted row goes, and one that was never here is no trouble") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.catchUp()
                phone.server.has(Note("a", 2, deletedAt = 99), Note("b", 3, deletedAt = 99))
                phone.catchUp() shouldBe done
                phone.shown().shouldBeEmpty()
                phone.passedOver().shouldBeEmpty()
                phone.cursor() shouldBe 3
            }

            test("when the connection goes, what came before it is kept and the rest comes later") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"))
                phone.server.answer = { since -> if (since == 2L) SyncResult.Failure(Offline) else null }
                phone.catchUp() shouldBe SyncResult.Failure(Offline)
                phone.shown().keys shouldBe setOf("a", "b")
                phone.cursor() shouldBe 2
                phone.server.answer = { null }
                phone.catchUp() shouldBe done
                phone.shown().keys shouldBe setOf("a", "b", "c")
            }

            test("a page that leads nowhere ends it, instead of being asked for again and again") {
                for (next in [null, 0L, 5L]) {
                    val phone = phone()
                    phone.store.saveProgress("ann", "notes", Progress(5))
                    phone.server.answer = { SyncResult.Success(SyncPage("notes", [], nextCursor = next, hasMore = true)) }
                    val result = phone.catchUp().shouldBeInstanceOf<SyncResult.Failure>()
                    result.failure.meaning shouldBe FailureMeaning.UNREADABLE_ANSWER
                    phone.server.asked.size shouldBe 1
                    phone.cursor() shouldBe 5
                }
            }

            test("rows without a cursor behind them are not taken, because nobody could say how far they reach") {
                val phone = phone()
                val row = Json.encodeToString(Note("a", 1, "A"))
                phone.server.answer = { SyncResult.Success(SyncPage("notes", [row], nextCursor = null, hasMore = false)) }
                phone.catchUp().shouldBeInstanceOf<SyncResult.Failure>()
                phone.shown().shouldBeEmpty()
            }

            test("stopped in the middle of a page, nothing of that page is kept") {
                val phone = phone()
                val firstIsSaved = CompletableDeferred<Unit>()
                val stuck =
                    object : MirrorTable<Note> by phone.table {
                        override suspend fun save(row: Note) {
                            if (row.id == "b") {
                                firstIsSaved.complete(Unit)
                                awaitCancellation()
                            }
                            phone.table.save(row)
                        }
                    }
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                coroutineScope {
                    val catchingUp = launch { phone.catchUp(SyncDomain(phone.notes.key, stuck)) }
                    firstIsSaved.await()
                    phone.shown().keys shouldBe setOf("a")
                    catchingUp.cancelAndJoin()
                }
                phone.shown().shouldBeEmpty()
                phone.cursor() shouldBe 0
                phone.passedOver().shouldBeEmpty()
            }

            test("cancelled while a row is being read, it stops, and the row isn't taken for a bad one") {
                val phone = phone()
                val cancelling =
                    object : KSerializer<Note> by Note.serializer() {
                        override fun deserialize(decoder: Decoder): Note = throw CancellationException("stopped")
                    }
                phone.server.has(Note("a", 1, "A"))
                shouldThrow<CancellationException> {
                    phone.catchUp(SyncDomain(SyncDomainKey("notes", cancelling), phone.table))
                }
                phone.cursor() shouldBe 0
                phone.passedOver().shouldBeEmpty()
            }
        }

        context("what is newer here stays") {
            test("an older revision never replaces a newer one, nor removes it") {
                val phone = phone()
                phone.table.rows["a"] = Note("a", 5, "new")
                phone.table.rows["b"] = Note("b", 5, "new")
                phone.server.has(Note("a", 3, "old"), Note("b", 4, deletedAt = 99))
                phone.catchUp() shouldBe done
                phone.shown() shouldBe mapOf("a" to "new", "b" to "new")
            }

            test("the same revision is written again, which puts a given-up edit right") {
                val phone = phone()
                phone.table.rows["a"] = Note("a", 3, "what the server refused")
                phone.server.has(Note("a", 3, "what it has"))
                phone.catchUp()
                phone.shown() shouldBe mapOf("a" to "what it has")
            }

            test("an unsent edit is not undone, by a change or by a delete, and the cursor moves on") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp()
                phone.edit("a", "mine")
                phone.edit("b", "mine too")
                phone.server.has(Note("a", 3, "theirs"), Note("b", 4, deletedAt = 99))
                phone.catchUp() shouldBe done
                phone.shown() shouldBe mapOf("a" to "mine", "b" to "mine too")
                phone.cursor() shouldBe 4
            }

            test("an edit made while the page was on its way counts too") {
                val phone = phone()
                phone.server.has(Note("a", 1, "theirs"))
                phone.server.beforeAnswer = { phone.edit("a", "mine") }
                phone.catchUp()
                phone.shown() shouldBe mapOf("a" to "mine")
            }

            test("it counts after signing out as well, when nothing is being sent") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.outbox.signedInAs(null)
                phone.server.has(Note("a", 1, "theirs"))
                phone.catchUp()
                phone.shown() shouldBe mapOf("a" to "mine")
            }

            test("a row can depend on the edits of another item, and is read again once they are over") {
                val phone = phone()
                val covers =
                    SyncDomain(
                        key = phone.notes.key,
                        table = phone.table,
                        rowsOf = { if (it.id == "cover of a") setOf("a") else emptySet() },
                    )
                phone.table.rows["a"] = Note("a", 1, "as it was")
                phone.edit("cover of a", "mine")
                phone.edit("b", "mine")
                phone.server.has(Note("a", 2, "theirs"), Note("b", 3, "theirs"))
                phone.catchUp(covers)
                phone.shown() shouldBe mapOf("a" to "as it was", "cover of a" to "mine", "b" to "theirs")
                phone.send()
                phone.readAgain(covers) shouldBe done
                phone.shown()["a"] shouldBe "theirs"
                phone.server.read shouldBe [["a"]]
            }

            test("a page that was on its way when an edit was accepted doesn't bring the old version back") {
                val phone = phone()
                phone.server.has(Note("a", 1, "old"))
                phone.edit("a", "mine")
                phone.server.beforeAnswer = { phone.send() }
                phone.catchUp()
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.owed() shouldBe ["a"]
            }
        }

        context("a row that can't be used") {
            test("one that can't be read is noted, the others are saved, and the cursor moves on") {
                val phone = phone()
                phone.table.rows["b"] = Note("b", 1, "as it was")
                phone.server.has(Note("a", 2, "A"), Note("c", 4, "C"))
                phone.server.hasText("b", 3, unreadable("b"))
                phone.catchUp() shouldBe done
                phone.shown() shouldBe mapOf("a" to "A", "b" to "as it was", "c" to "C")
                phone.cursor() shouldBe 4
                val noted = phone.passedOver().single()
                noted.itemId shouldBe "b"
                noted.appVersion shouldBe "1.0"
            }

            test("one without a readable id is noted without it") {
                for (text in [GIBBERISH, "[]", "{}", """{"id":null}""", """{"id":{}}"""]) {
                    val phone = phone()
                    phone.server.hasText("x", 1, text)
                    phone.catchUp() shouldBe done
                    phone.passedOver().map { it.itemId } shouldBe [null]
                    phone.cursor() shouldBe 1
                }
            }

            test("one of a kind that is sent as plain text is noted without an id") {
                val phone = phone()
                val asText =
                    object : KSerializer<Note> {
                        override val descriptor = PrimitiveSerialDescriptor("NoteAsText", PrimitiveKind.STRING)

                        override fun serialize(
                            encoder: Encoder,
                            value: Note,
                        ) = encoder.encodeString(value.text)

                        override fun deserialize(decoder: Decoder): Note = Note("a", 1, decoder.decodeString())
                    }
                phone.server.hasText("a", 1, """{"id":"a"}""")
                phone.catchUp(SyncDomain(SyncDomainKey("notes", asText), phone.table)) shouldBe done
                phone.passedOver().map { it.itemId } shouldBe [null]
                phone.cursor() shouldBe 1
            }

            test("one that can't be saved or removed is noted as well") {
                val phone = phone()
                phone.table.rows["b"] = Note("b", 1, "B")
                phone.table.refuses = setOf("a", "b")
                phone.server.has(Note("a", 2, "A"), Note("b", 3, deletedAt = 99), Note("c", 4, "C"))
                phone.catchUp() shouldBe done
                phone.shown() shouldBe mapOf("b" to "B", "c" to "C")
                phone.passedOver().map { it.itemId } shouldBe ["a", "b"]
                phone.passedOver().map { it.error }.distinct() shouldBe ["IllegalStateException"]
            }

            test("what one wrote before it failed is undone, and the rest of the page is kept") {
                val phone = phone()
                val halfway =
                    object : MirrorTable<Note> by phone.table {
                        override suspend fun save(row: Note) {
                            phone.table.save(row)
                            check(row.id != "b") { "failed after writing" }
                        }
                    }
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp(SyncDomain(phone.notes.key, halfway)) shouldBe done
                phone.shown() shouldBe mapOf("a" to "A")
                phone.passedOver().map { it.itemId } shouldBe ["b"]
                phone.cursor() shouldBe 2
            }

            test("the note goes once the row comes in a form that works") {
                val phone = phone()
                phone.server.hasText("a", 1, unreadable("a"))
                phone.server.hasText("b", 2, unreadable("b"))
                phone.catchUp()
                phone.server.has(Note("a", 3, "A"))
                phone.catchUp()
                phone.passedOver().map { it.itemId } shouldBe ["b"]
            }
        }

        context("reading everything") {
            test("what the server no longer has goes, and the rest is brought up to date") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"))
                phone.catchUp()
                phone.server.forgets("b")
                phone.server.has(Note("d", 4, "D"))
                phone.readAll() shouldBe done
                phone.shown() shouldBe mapOf("a" to "A", "c" to "C", "d" to "D")
                phone.cursor() shouldBe 4
            }

            test("if it is cut short, nothing is removed and the cursor stays") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"), Note("d", 4, "D"))
                phone.catchUp()
                phone.server.forgets("a")
                phone.server.answer = { since -> if (since > 0) SyncResult.Failure(Offline) else null }
                phone.readAll() shouldBe SyncResult.Failure(Offline)
                phone.shown().keys shouldBe setOf("a", "b", "c", "d")
                phone.cursor() shouldBe 4
            }

            test("a server with nothing leaves nothing, and the next pull starts from the beginning") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"))
                phone.catchUp()
                phone.server.forgets("a")
                phone.readAll() shouldBe done
                phone.shown().shouldBeEmpty()
                phone.cursor() shouldBe 0
            }

            test("what Ann made or changed and the server has not accepted stays") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp()
                phone.edit("a", "changed")
                phone.edit("new", "made here", EditKind.CREATE)
                phone.table.rows["refused"] = Note("refused", 0, "made here, refused")
                for (id in ["a", "b"]) phone.server.forgets(id)
                phone.readAll() shouldBe done
                phone.shown().keys shouldBe setOf("a", "new", "refused")
            }

            test("a row that came but can't be read counts as there") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp()
                phone.server.hasText("a", 3, unreadable("a"))
                phone.server.forgets("b")
                phone.readAll() shouldBe done
                phone.shown() shouldBe mapOf("a" to "A")
            }

            test("if a row came without a readable id, nothing is removed, because it could be any of them") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp()
                phone.server.hasText("a", 3, GIBBERISH)
                phone.server.forgets("b")
                phone.readAll() shouldBe done
                phone.shown().keys shouldBe setOf("a", "b")
                phone.passedOver().map { it.itemId } shouldBe [null]
            }

            test("an id in a row of a kind that doesn't send its own is not taken for it, and nothing is removed") {
                val phone = phone()
                val table = MemoryTable<Tagging>()
                table.save(Tagging("n1", "t1", revision = 1))
                phone.server.hasText("n1:t1", 2, """{"id":"something else","note":"n1","tag":"t1","revision":"?"}""")
                phone.client.readAll("ann", SyncDomain(SyncDomainKey("notes", Tagging.serializer()), table)) shouldBe done
                table.rows.keys shouldBe setOf("n1:t1")
                phone.passedOver().map { it.itemId } shouldBe [null]
            }

            test("once every row has a readable id, the note without one goes") {
                val phone = phone()
                phone.server.hasText("a", 1, GIBBERISH)
                phone.catchUp()
                phone.server.has(Note("a", 2, "A"))
                phone.catchUp()
                phone.passedOver().map { it.itemId } shouldBe [null]
                phone.readAll()
                phone.passedOver().shouldBeEmpty()
            }

            test("a row that arrived or changed in the meantime is not removed") {
                val phone = phone()
                phone.table.rows["changed"] = Note("changed", 1, "old")
                phone.server.has(Note("a", 2, "A"))
                phone.server.beforeAnswer = {
                    phone.table.rows["changed"] = Note("changed", 3, "new")
                    phone.table.rows["arrived"] = Note("arrived", 4, "new")
                }
                phone.readAll() shouldBe done
                phone.shown().keys shouldBe setOf("a", "changed", "arrived")
            }

            test("a row that can't be removed is noted, and the others go") {
                val phone = phone()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.catchUp()
                phone.table.refuses = setOf("a")
                for (id in ["a", "b"]) phone.server.forgets(id)
                phone.readAll() shouldBe done
                phone.shown().keys shouldBe setOf("a")
                phone.passedOver().map { it.itemId } shouldBe ["a"]
            }
        }

        context("reading items again") {
            test("an accepted edit is replaced by what the server made of it, once") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.send()
                phone.server.has(Note("a", 5, "mine, tidied"))
                phone.readAgain() shouldBe done
                phone.table.rows["a"] shouldBe Note("a", 5, "mine, tidied")
                phone.owed().shouldBeEmpty()
                phone.readAgain() shouldBe done
                phone.server.read shouldBe [["a"]]
            }

            test("a refused change goes back to the server's version, and is kept to be tried again") {
                val phone = phone()
                phone.server.has(Note("a", 1, "theirs"))
                phone.catchUp()
                val id = phone.edit("a", "mine")
                phone.send(refused)
                phone.readAgain() shouldBe done
                phone.shown() shouldBe mapOf("a" to "theirs")
                phone.outbox
                    .givenUp()
                    .first()
                    .map { it.id } shouldBe [id]
            }

            test("an item somebody deleted meanwhile goes, whether the server says so or leaves it out") {
                for (isSaid in [true, false]) {
                    val phone = phone()
                    phone.server.has(Note("a", 1, "A"))
                    phone.catchUp()
                    phone.edit("a", "mine")
                    phone.send(refused)
                    if (isSaid) phone.server.has(Note("a", 2, deletedAt = 99)) else phone.server.forgets("a")
                    phone.readAgain() shouldBe done
                    phone.shown().shouldBeEmpty()
                }
            }

            test("a refused new item stays until Ann lets it go, even if the server says it was deleted") {
                for (kind in [EditKind.CREATE, EditKind.UPSERT]) {
                    for (isSaidDeleted in [true, false]) {
                        val phone = phone()
                        val id = phone.edit("new", "made here", kind)
                        phone.send(refused)
                        if (isSaidDeleted) phone.server.has(Note("new", 1, deletedAt = 99))
                        phone.readAgain() shouldBe done
                        phone.owed().shouldBeEmpty()
                        phone.catchUp() shouldBe done
                        phone.readAll() shouldBe done
                        phone.shown() shouldBe mapOf("new" to "made here")
                        phone.outbox.dismiss(id)
                        phone.readAgain() shouldBe done
                        phone.shown().shouldBeEmpty()
                    }
                }
            }

            test("a new item whose creation failed but did land is shown as the server has it") {
                val phone = phone()
                phone.edit("new", "made here", EditKind.CREATE)
                phone.send(refused)
                phone.server.has(Note("new", 1, "landed"))
                phone.readAgain() shouldBe done
                phone.shown() shouldBe mapOf("new" to "landed")
            }

            test("an item with another edit waiting is not asked for yet") {
                val phone = phone()
                phone.edit("a", "first")
                phone.send()
                phone.edit("a", "second")
                phone.readAgain() shouldBe done
                phone.server.read.shouldBeEmpty()
                phone.shown() shouldBe mapOf("a" to "second")
                phone.owed() shouldBe ["a"]
            }

            test("an edit made while the answer was on its way is kept, sent or not") {
                for (isSent in [true, false]) {
                    val phone = phone()
                    phone.server.has(Note("a", 1, "first"))
                    phone.edit("a", "first")
                    phone.send()
                    phone.server.beforeReadArrives = {
                        phone.edit("a", "second")
                        if (isSent) phone.send()
                    }
                    phone.readAgain() shouldBe done
                    phone.shown() shouldBe mapOf("a" to "second")
                    phone.server.beforeReadArrives = {}
                    if (!isSent) phone.send()
                    phone.owed() shouldBe ["a"]
                    phone.server.has(Note("a", 2, "second, tidied"))
                    phone.readAgain() shouldBe done
                    phone.shown() shouldBe mapOf("a" to "second, tidied")
                    phone.owed().shouldBeEmpty()
                }
            }

            test("when the connection goes, the items are still owed") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.send()
                phone.server.readAnswer = { SyncResult.Failure(Offline) }
                phone.readAgain() shouldBe SyncResult.Failure(Offline)
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.owed() shouldBe ["a"]
            }

            test("stopped while the answer is on its way, the item is still owed, and the next try works") {
                val phone = phone()
                phone.edit("a", "mine")
                phone.send()
                phone.server.has(Note("a", 1, "theirs"))
                val asked = CompletableDeferred<Unit>()
                phone.server.beforeReadArrives = {
                    asked.complete(Unit)
                    awaitCancellation()
                }
                coroutineScope {
                    val reading = launch { phone.readAgain() }
                    asked.await()
                    reading.cancelAndJoin()
                }
                phone.owed() shouldBe ["a"]
                phone.passedOver().shouldBeEmpty()
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.server.beforeReadArrives = {}
                phone.readAgain() shouldBe done
                phone.shown() shouldBe mapOf("a" to "theirs")
                phone.owed().shouldBeEmpty()
            }

            test("trouble with one domain doesn't hold up the others") {
                val phone = phone()
                val broken =
                    SyncDomain(
                        key = SyncDomainKey("broken", Note.serializer()),
                        table = MemoryTable(),
                        rowsOf = { if (it.id == "b") setOf("b") else emptySet() },
                    )
                phone.edit("a", "mine")
                phone.edit("b", "mine")
                phone.send()
                phone.server.has(Note("a", 1, "theirs"), Note("b", 2, "theirs"))
                phone.server.failsReading = "broken"
                phone.server.readFailure = { refused.failure }
                phone.client.readAgain("ann", [broken, phone.notes]) shouldBe refused
                phone.shown() shouldBe mapOf("a" to "theirs", "b" to "theirs")
                phone.owed() shouldBe ["b"]
            }

            test("many items are asked for a few at a time") {
                val phone = phone()
                for (id in ["a", "b", "c"]) phone.edit(id, "mine")
                phone.send()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"), Note("c", 3, "C"))
                phone.readAgain() shouldBe done
                phone.server.read.map { it.size } shouldBe [2, 1]
                phone.shown() shouldBe mapOf("a" to "A", "b" to "B", "c" to "C")
            }

            test("an answer that says there is more removes nothing, because the rest may be in it") {
                val phone = phone()
                phone.table.rows["a"] = Note("a", 1, "A")
                phone.edit("a", "mine")
                phone.send()
                phone.server.readAnswer = { SyncResult.Success(SyncPage("notes", [], nextCursor = null, hasMore = true)) }
                phone.readAgain().shouldBeInstanceOf<SyncResult.Failure>()
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.owed() shouldBe ["a"]
            }

            test("if a row comes back without a readable id, nothing is removed, and what was asked for is noted") {
                val phone = phone()
                phone.table.rows["a"] = Note("a", 1, "A")
                phone.edit("a", "mine")
                phone.send()
                phone.server.hasText("a", 2, GIBBERISH)
                phone.readAgain() shouldBe done
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.passedOver().map { it.itemId } shouldBe [null, "a"]
            }
        }

        context("after an update of the app") {
            test("what the last version passed over is tried again, once per version") {
                val phone = phone()
                phone.server.hasText("a", 1, unreadable("a"))
                phone.server.hasText("b", 2, unreadable("b"))
                phone.catchUp()
                phone.readAgain() shouldBe done
                phone.server.read.shouldBeEmpty()

                phone.server.has(Note("a", 1, "A"))
                val updated = phone.updated("2.0")
                updated.readAgain("ann", [phone.notes]) shouldBe done
                phone.shown() shouldBe mapOf("a" to "A")
                phone.passedOver().map { it.itemId to it.appVersion } shouldBe ["b" to "2.0"]
                updated.readAgain("ann", [phone.notes]) shouldBe done
                phone.server.read shouldBe [["a", "b"]]
            }

            test("one the server no longer has goes, and so does its note") {
                val phone = phone()
                phone.table.rows["a"] = Note("a", 1, "A")
                phone.server.hasText("a", 2, unreadable("a"))
                phone.catchUp()
                phone.server.forgets("a")
                phone.updated("2.0").readAgain("ann", [phone.notes]) shouldBe done
                phone.shown().shouldBeEmpty()
                phone.passedOver().shouldBeEmpty()
            }

            test("if there was one without an id, everything is read again") {
                val phone = phone()
                phone.server.hasText("a", 1, GIBBERISH)
                phone.catchUp()
                phone.server.has(Note("a", 1, "A"))
                phone.updated("2.0").readAgain("ann", [phone.notes]) shouldBe done
                phone.shown() shouldBe mapOf("a" to "A")
                phone.passedOver().shouldBeEmpty()
            }

            test("what reading everything has put right is not asked for again") {
                val phone = phone()
                phone.server.hasText("a", 1, GIBBERISH)
                phone.server.hasText("b", 2, unreadable("b"))
                phone.catchUp()
                phone.server.has(Note("a", 1, "A"), Note("b", 2, "B"))
                phone.updated("2.0").readAgain("ann", [phone.notes]) shouldBe done
                phone.shown() shouldBe mapOf("a" to "A", "b" to "B")
                phone.server.read.shouldBeEmpty()
            }

            test("an item whose answer had no readable id is asked for again by name, and goes if it is gone") {
                val phone = phone()
                phone.edit("a", "mine", EditKind.CREATE)
                phone.send()
                phone.server.hasText("a", 1, GIBBERISH)
                phone.readAgain() shouldBe done
                phone.shown() shouldBe mapOf("a" to "mine")
                phone.server.forgets("a")
                phone.updated("2.0").readAgain("ann", [phone.notes]) shouldBe done
                phone.shown().shouldBeEmpty()
                phone.passedOver().shouldBeEmpty()
            }

            test("one with an unsent edit is not asked for until that is over") {
                val phone = phone()
                phone.server.hasText("a", 1, unreadable("a"))
                phone.catchUp()
                phone.edit("a", "mine")
                phone.server.has(Note("a", 1, "theirs"))
                val updated = phone.updated("2.0")
                updated.readAgain("ann", [phone.notes]) shouldBe done
                phone.server.read.shouldBeEmpty()
                phone.send()
                updated.readAgain("ann", [phone.notes]) shouldBe done
                phone.shown() shouldBe mapOf("a" to "theirs")
                phone.passedOver().shouldBeEmpty()
            }

            test("a refused new item that was passed over is asked for once, and stays") {
                val phone = phone()
                phone.edit("new", "made here", EditKind.CREATE)
                phone.send(refused)
                phone.readAgain()
                phone.store.savePassedOver(PassedOver("ann", "notes", "new", appVersion = "1.0", error = "any"))
                phone.server.read.clear()
                val updated = phone.updated("2.0")
                repeat(2) { updated.readAgain("ann", [phone.notes]) shouldBe done }
                phone.server.read shouldBe [["new"]]
                phone.shown() shouldBe mapOf("new" to "made here")
            }
        }
    })
