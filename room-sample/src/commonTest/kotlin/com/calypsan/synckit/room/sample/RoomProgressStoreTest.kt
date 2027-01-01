package com.calypsan.synckit.room.sample

import androidx.room3.Room
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import com.calypsan.synckit.client.MirrorTable
import com.calypsan.synckit.client.Progress
import com.calypsan.synckit.client.SyncClient
import com.calypsan.synckit.client.SyncDomain
import com.calypsan.synckit.client.SyncServer
import com.calypsan.synckit.client.room.RoomProgressStore
import com.calypsan.synckit.client.testing.progressStoreTests
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.OutboxChannel
import com.calypsan.synckit.outbox.room.RoomOutboxStore
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds

/** A note as the server sends it. */
@Serializable
private data class SentNote(
    override val id: String,
    override val revision: Long,
    val text: String,
    override val deletedAt: Long? = null,
) : SyncPayload

private class NoteTable(
    private val dao: NoteDao,
    private val afterSaving: suspend (SentNote) -> Unit,
) : MirrorTable<SentNote> {
    override suspend fun save(row: SentNote) {
        dao.save(Note(row.id, row.text, row.revision))
        afterSaving(row)
    }

    override suspend fun remove(id: String) = dao.delete(id)

    override suspend fun revisionOf(id: String): Long? = dao.revisionOf(id)

    override suspend fun revisions(): Map<String, Long> = dao.all().associate { it.id to it.revision }
}

private val edits = OutboxChannel("notes", String.serializer(), EditKind.entries.toSet(), isSafeToRepeat = true)

/** An app on [database], whose server has the notes a, b and c. */
private class SampleApp(
    private val database: SampleDatabase,
    afterSaving: suspend (SentNote) -> Unit = {},
) {
    val progress = RoomProgressStore(database, database.progress())
    private val rows = ["a", "b", "c"].mapIndexed { at, id -> SentNote(id, at + 1L, "theirs") }
    private val server =
        object : SyncServer {
            override suspend fun pull(
                domain: String,
                since: Long,
                limit: Int,
            ): SyncResult<SyncPage> {
                val newer = rows.filter { it.revision > since }
                return answer(domain, newer.take(limit), hasMore = newer.size > limit)
            }

            override suspend fun read(
                domain: String,
                ids: List<String>,
            ): SyncResult<SyncPage> = answer(domain, rows.filter { it.id in ids }, hasMore = false)
        }

    private fun answer(
        domain: String,
        page: List<SentNote>,
        hasMore: Boolean,
    ) = SyncResult.Success(
        SyncPage(
            domain = domain,
            items = page.map { Json.encodeToString(it) },
            nextCursor = page.lastOrNull()?.revision,
            hasMore = hasMore,
        ),
    )

    val outbox =
        Outbox(
            store = RoomOutboxStore(database, database.outbox()),
            channels = [edits],
            sender = { SyncResult.Success(Unit) },
            json = Json,
            clock = Clock.System,
            newId = { "e1" },
        )
    private val client = SyncClient(server, progress, outbox, Json, appVersion = "1.0", clock = Clock.System)
    private val notes =
        SyncDomain(SyncDomainKey("notes", SentNote.serializer()), NoteTable(database.notes(), afterSaving))

    suspend fun catchUp() = client.catchUp("ann", notes)

    suspend fun readAgain() = client.readAgain("ann", [notes])

    suspend fun edit(id: String) = outbox.edit("ann", edits, id, "mine", EditKind.UPSERT) { database.notes().save(Note(id, "mine")) }

    suspend fun shown(): List<String> = database.notes().all().map { "${it.id}: ${it.text}" }
}

class RoomProgressStoreTest :
    FunSpec({
        // Two stores that waited for each other's transaction would never finish.
        timeout = 30.seconds.inWholeMilliseconds

        val opened = mutableListOf<SampleDatabase>()

        fun open(): SampleDatabase =
            Room
                .inMemoryDatabaseBuilder<SampleDatabase>()
                .setDriver(BundledSQLiteDriver())
                .build()
                .also { database -> opened += database }

        afterTest {
            for (database in opened) database.close()
            opened.clear()
        }

        progressStoreTests {
            val database = open()
            RoomProgressStore(database, database.progress())
        }

        test("rows are saved beside an unsent edit in the same database, which stays") {
            val database = open()
            val app = SampleApp(database)
            val id = app.edit("b")
            val queued = database.outbox().find(id).shouldNotBeNull()
            app.catchUp() shouldBe SyncResult.Success(Unit)
            database.outbox().find(id) shouldBe queued
            app.shown() shouldBe ["a: theirs", "b: mine", "c: theirs"]
            app.progress.progress("ann", "notes") shouldBe Progress(3)
        }

        test("once the edit is accepted, its item is read again") {
            val app = SampleApp(open())
            app.outbox.signedInAs("ann")
            val _ = app.edit("b")
            app.catchUp() shouldBe SyncResult.Success(Unit)
            app.outbox
                .sendWave()
                .sent.size shouldBe 1
            app.readAgain() shouldBe SyncResult.Success(Unit)
            app.shown() shouldBe ["a: theirs", "b: theirs", "c: theirs"]
            app.outbox.repairs("ann") shouldBe []
        }

        test("what a row wrote before it failed is undone, and the rest of its page is kept") {
            val app = SampleApp(open()) { check(it.id != "b") { "failed after writing" } }
            app.catchUp() shouldBe SyncResult.Success(Unit)
            app.shown() shouldBe ["a: theirs", "c: theirs"]
            app.progress.passedOver("ann", "notes").map { it.itemId } shouldBe ["b"]
            app.progress.progress("ann", "notes") shouldBe Progress(3)
        }

        test("a page cancelled halfway leaves neither rows nor progress, and the next try works") {
            val database = open()
            val reachedB = CompletableDeferred<Unit>()
            val stuck =
                SampleApp(database) { row ->
                    if (row.id == "b") {
                        reachedB.complete(Unit)
                        awaitCancellation()
                    }
                }
            coroutineScope {
                val catchingUp = launch { stuck.catchUp() }
                reachedB.await()
                catchingUp.cancelAndJoin()
            }
            stuck.shown() shouldBe []
            stuck.progress.progress("ann", "notes") shouldBe null
            val app = SampleApp(database)
            app.catchUp() shouldBe SyncResult.Success(Unit)
            app.shown() shouldBe ["a: theirs", "b: theirs", "c: theirs"]
            app.progress.progress("ann", "notes") shouldBe Progress(3)
            app.progress.passedOver("ann", "notes") shouldBe []
        }

        test("the tables keep their form") {
            // A change here breaks every app's database until it migrates. Never make one without saying so in the release.
            val schema = open().schema()
            schema.of("sync_progress") shouldBe
                [
                    "CREATE TABLE `sync_progress` (" +
                        "`owner` TEXT NOT NULL, `domain` TEXT NOT NULL, `cursor` INTEGER NOT NULL, " +
                        "`history` TEXT, `forgottenUpTo` INTEGER NOT NULL, `checkedAt` INTEGER, " +
                        "`isInDoubt` INTEGER NOT NULL, " +
                        "PRIMARY KEY(`owner`, `domain`))",
                ]
            schema.of("sync_passed_over") shouldBe
                [
                    "CREATE TABLE `sync_passed_over` (" +
                        "`owner` TEXT NOT NULL, `domain` TEXT NOT NULL, `hasItemId` INTEGER NOT NULL, " +
                        "`itemId` TEXT NOT NULL, `appVersion` TEXT NOT NULL, `error` TEXT NOT NULL, " +
                        "PRIMARY KEY(`owner`, `domain`, `hasItemId`, `itemId`))",
                ]
        }
    })
