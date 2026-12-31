package com.calypsan.synckit.outbox.room.sample

import androidx.room3.Room
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.OutboxChannel
import com.calypsan.synckit.outbox.room.RoomOutboxStore
import com.calypsan.synckit.outbox.testing.outboxStoreTests
import io.kotest.assertions.throwables.shouldThrowAny
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.time.Clock

private val notes = OutboxChannel("notes", String.serializer(), setOf(EditKind.CREATE), isSafeToRepeat = true)

class RoomOutboxStoreTest :
    FunSpec({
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

        outboxStoreTests {
            val database = open()
            RoomOutboxStore(database, database.outbox())
        }

        test("the app's row and the queued edit are saved together, or not at all") {
            val database = open()
            val store = RoomOutboxStore(database, database.outbox())
            val outbox =
                Outbox(
                    store = store,
                    channels = [notes],
                    sender = { SyncResult.Success(Unit) },
                    json = Json,
                    clock = Clock.System,
                    newId = { "always the same" },
                )

            suspend fun make(id: String) =
                outbox.edit("ann", notes, id, "text", EditKind.CREATE) { database.notes().insert(Note(id, "text")) }

            val _ = make("n1")
            // Its row goes in, and then the edit can't: the id is taken.
            shouldThrowAny { make("n2") }
            database.notes().all().map { it.id } shouldBe ["n1"]
            store.edits("ann", EditState.WAITING).map { it.item.id } shouldBe ["n1"]
        }

        test("an edit cancelled halfway leaves neither the app's row nor the queued edit, and the next one works") {
            val database = open()
            val store = RoomOutboxStore(database, database.outbox())
            var ids = 0
            val outbox =
                Outbox(
                    store = store,
                    channels = [notes],
                    sender = { SyncResult.Success(Unit) },
                    json = Json,
                    clock = Clock.System,
                    newId = { "e${++ids}" },
                )
            coroutineScope {
                val hasWritten = CompletableDeferred<Unit>()
                val editing =
                    launch {
                        val _ =
                            outbox.edit("ann", notes, "n1", "text", EditKind.CREATE) {
                                database.notes().insert(Note("n1", "text"))
                                hasWritten.complete(Unit)
                                awaitCancellation()
                            }
                    }
                hasWritten.await()
                editing.cancelAndJoin()
            }
            database.notes().all() shouldBe []
            store.edits("ann", EditState.WAITING) shouldBe []
            val next = outbox.edit("ann", notes, "n2", "text", EditKind.CREATE) {}
            store.edits("ann", EditState.WAITING).map { it.id } shouldBe [next]
        }

        test("the tables keep their form") {
            // A change here breaks every app's database until it migrates. Never make one without saying so in the release.
            val schema = open().schema()
            schema.of("outbox_edit") shouldBe
                [
                    "CREATE TABLE `outbox_edit` (" +
                        "`id` TEXT NOT NULL, `owner` TEXT NOT NULL, `channel` TEXT NOT NULL, `itemId` TEXT NOT NULL, " +
                        "`kind` TEXT NOT NULL, `payload` TEXT NOT NULL, `queuedAt` INTEGER NOT NULL, " +
                        "`state` TEXT NOT NULL, `failures` INTEGER NOT NULL, `lastTriedAt` INTEGER, " +
                        "`lastError` TEXT, `mayHaveLanded` INTEGER NOT NULL, `waitsFor` TEXT NOT NULL, PRIMARY KEY(`id`))",
                    "CREATE INDEX `index_outbox_edit_owner_channel_itemId` " +
                        "ON `outbox_edit` (`owner`, `channel`, `itemId`)",
                    "CREATE INDEX `index_outbox_edit_owner_state_queuedAt` " +
                        "ON `outbox_edit` (`owner`, `state`, `queuedAt`)",
                ]
            schema.of("outbox_repair") shouldBe
                [
                    "CREATE TABLE `outbox_repair` (" +
                        "`owner` TEXT NOT NULL, `channel` TEXT NOT NULL, `itemId` TEXT NOT NULL, " +
                        "`requestId` TEXT NOT NULL, PRIMARY KEY(`owner`, `channel`, `itemId`))",
                ]
        }
    })
