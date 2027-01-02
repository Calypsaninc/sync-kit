package com.calypsan.synckit.server

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DigestComputer
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

@Serializable
private data class Note(
    override val id: String,
    override val revision: Long,
    val text: String = "",
    override val deletedAt: Long? = null,
) : SyncPayload

private class MemoryTable(
    private val rows: Map<String, List<Note>>,
) : SourceTable<Note> {
    /** How many rows were asked for, each time. */
    val limits = mutableListOf<Int>()

    /** What it throws instead of answering, if anything. */
    var trouble: Exception? = null

    private fun of(owner: String): List<Note> {
        trouble?.let { throw it }
        return rows[owner].orEmpty()
    }

    override suspend fun above(
        owner: String,
        since: Long,
        limit: Int,
    ): List<Note> {
        limits += limit
        return of(owner).filter { it.revision > since }.sortedBy { it.revision }.take(limit)
    }

    override suspend fun read(
        owner: String,
        ids: List<String>,
    ): List<Note> = of(owner).filter { it.id in ids }

    override suspend fun revisions(
        owner: String,
        upTo: Long,
    ): Map<String, Long> = of(owner).filter { it.deletedAt == null && it.revision <= upTo }.associate { it.id to it.revision }
}

private val a = Note("a", 1, "A")
private val b = Note("b", 3, "B")
private val gone = Note("gone", 5, deletedAt = 99)
private val hers = Note("hers", 4, "secret")

/** A server with Ann's notes, one of Bea's, and no tags at all. */
private class Server(
    mostAtOnce: Int = 3,
) {
    val notes = MemoryTable(mapOf("ann" to [b, gone, a], "bea" to [hers]))
    private val domains =
        listOf("notes" to notes, "tags" to MemoryTable(emptyMap())).map { [name, table] ->
            ServedDomain(SyncDomainKey(name, Note.serializer()), table)
        }
    val answers = SyncAnswers(domains, Json, mostAtOnce)
}

private fun SyncResult<SyncPage>.page(): SyncPage = shouldBeInstanceOf<SyncResult.Success<SyncPage>>().value

private fun SyncPage.notes(): List<Note> = items.map { Json.decodeFromString(it) }

private fun digestOf(
    cursor: Long,
    vararg notes: Note,
): DomainDigest = DigestComputer.compute(cursor, notes.map { it.id to it.revision })

class SyncAnswersTest :
    FunSpec({
        context("what changed") {
            test("is every domain with something above its cursor, a delete included") {
                val answers = Server().answers
                answers.changes("ann", mapOf("notes" to 0L, "tags" to 0L)) shouldBe Changes(setOf("notes"))
                answers.changes("ann", mapOf("notes" to 3L)) shouldBe Changes(setOf("notes"))
                answers.changes("ann", mapOf("notes" to 5L)) shouldBe Changes(emptySet())
            }

            test("leaves out what somebody else changed") {
                Server().answers.changes("bea", mapOf("notes" to 4L)) shouldBe Changes(emptySet())
            }

            test("leaves out a domain the server doesn't have, and one that wasn't asked about") {
                val answers = Server().answers
                answers.changes("ann", mapOf("workouts" to 0L)) shouldBe Changes(emptySet())
                answers.changes("ann", emptyMap()) shouldBe Changes(emptySet())
            }

            test("is found without reading more than one row") {
                val server = Server()
                val _ = server.answers.changes("ann", mapOf("notes" to 0L))
                server.notes.limits shouldBe [1]
            }
        }

        context("a page") {
            test("has the next rows, lowest first, and says where the next one starts") {
                val answers = Server().answers
                val first = answers.pull("ann", "notes", since = 0, limit = 2).page()
                first.domain shouldBe "notes"
                first.notes() shouldBe [a, b]
                first.nextCursor shouldBe 3
                first.hasMore shouldBe true
                val last = answers.pull("ann", "notes", since = 3, limit = 2).page()
                last.notes() shouldBe [gone]
                last.nextCursor shouldBe 5
                last.hasMore shouldBe false
            }

            test("that ends with the very last row says that there is no more") {
                val page = Server().answers.pull("ann", "notes", since = 1, limit = 2).page()
                page.notes() shouldBe [b, gone]
                page.hasMore shouldBe false
            }

            test("with nothing in it has no cursor") {
                Server().answers.pull("ann", "notes", since = 5, limit = 2).page() shouldBe
                    SyncPage("notes", [], nextCursor = null, hasMore = false)
            }

            test("only has the rows of who asks") {
                Server()
                    .answers
                    .pull("bea", "notes", since = 0, limit = 3)
                    .page()
                    .notes()
                    .map { it.id } shouldBe ["hers"]
                Server()
                    .answers
                    .pull("carl", "notes", since = 0, limit = 3)
                    .page()
                    .notes() shouldBe []
            }

            test("is never longer than the server allows, and then says that there is more") {
                val server = Server(mostAtOnce = 2)
                val page = server.answers.pull("ann", "notes", since = 0, limit = Int.MAX_VALUE).page()
                page.notes() shouldBe [a, b]
                page.hasMore shouldBe true
                server.notes.limits shouldBe [3]
            }

            test("has at least one row, or the device would ask forever") {
                for (limit in [0, -1]) {
                    val page = Server().answers.pull("ann", "notes", since = 0, limit = limit).page()
                    page.notes() shouldBe [a]
                    page.hasMore shouldBe true
                }
            }

            test("of a domain the server doesn't have is refused by name") {
                Server().answers.pull("ann", "workouts", since = 0, limit = 2) shouldBe
                    SyncResult.Failure(SyncError.UnknownDomain("workouts"))
            }
        }

        context("reading items") {
            test("gives those that are there, deleted ones included, in one page") {
                val page = Server().answers.read("ann", "notes", ["gone", "a", "never"]).page()
                page.notes().toSet() shouldBe setOf(a, gone)
                page.hasMore shouldBe false
            }

            test("somebody else's looks like one that isn't there") {
                val answers = Server().answers
                answers.read("ann", "notes", ["hers"]) shouldBe answers.read("ann", "notes", ["never"])
                answers.read("bea", "notes", ["hers", "a"]).page().notes() shouldBe [hers]
            }

            test("more than the server allows is refused, because what is left out would look deleted") {
                val answers = Server().answers
                answers.read("ann", "notes", ["a", "b", "gone", "never"]) shouldBe
                    SyncResult.Failure(SyncError.TooManyIds(requested = 4, maxIds = 3))
                answers
                    .read("ann", "notes", ["a", "b", "gone"])
                    .page()
                    .notes()
                    .size shouldBe 3
            }

            test("of a domain the server doesn't have is refused by name") {
                Server().answers.read("ann", "workouts", ["a"]) shouldBe
                    SyncResult.Failure(SyncError.UnknownDomain("workouts"))
            }
        }

        test("a fingerprint is of what the person has up to the cursor, without what was deleted") {
            val answers = Server().answers
            answers.digests("ann", mapOf("notes" to 5L, "tags" to 0L, "workouts" to 0L)) shouldBe
                mapOf("notes" to digestOf(5, a, b), "tags" to digestOf(0))
            answers.digests("ann", mapOf("notes" to 2L)) shouldBe mapOf("notes" to digestOf(2, a))
            answers.digests("bea", mapOf("notes" to 5L)) shouldBe mapOf("notes" to digestOf(5, hers))
        }

        test("a table that fails or is cancelled gives no answer, because an empty one would say that nothing is there") {
            val server = Server()
            val answers = server.answers
            for (trouble in [IllegalStateException("the disk is broken"), CancellationException("stopped")]) {
                server.notes.trouble = trouble
                val asked: List<suspend () -> Any> =
                    [
                        { answers.changes("ann", mapOf("notes" to 0L)) },
                        { answers.pull("ann", "notes", since = 0, limit = 2) },
                        { answers.read("ann", "notes", ["a"]) },
                        { answers.digests("ann", mapOf("notes" to 5L)) },
                    ]
                for (ask in asked) shouldThrow<IllegalStateException> { ask() } shouldBe trouble
            }
            server.notes.trouble = null
            answers.read("ann", "notes", ["a"]).page().notes() shouldBe [a]
        }

        test("two domains can't have the same name, and a page holds at least one row and can be asked for") {
            val notes = ServedDomain(SyncDomainKey("notes", Note.serializer()), MemoryTable(emptyMap()))
            shouldThrow<IllegalArgumentException> { SyncAnswers([notes, notes], Json) }
            val _ = SyncAnswers([notes], Json)
            val _ = SyncAnswers([notes], Json, mostAtOnce = Int.MAX_VALUE - 1)
            for (none in [0, Int.MAX_VALUE]) {
                shouldThrow<IllegalArgumentException> { SyncAnswers([notes], Json, mostAtOnce = none) }
            }
        }
    })
