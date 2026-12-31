package com.calypsan.synckit.outbox.room.sample

import androidx.room3.Room
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.Repair
import com.calypsan.synckit.outbox.room.RoomOutboxStore
import io.kotest.core.spec.style.FunSpec
import io.kotest.engine.spec.tempdir
import io.kotest.matchers.shouldBe
import kotlin.time.Instant

class ReopenedDatabaseTest :
    FunSpec({
        test("edits and repairs are still there after the app is closed and opened again") {
            val file = tempdir().resolve("app.db").path

            suspend fun <R> withStore(use: suspend (RoomOutboxStore) -> R): R {
                val database = Room.databaseBuilder<SampleDatabase>(file).setDriver(BundledSQLiteDriver()).build()
                return try {
                    use(RoomOutboxStore(database, database.outbox()))
                } finally {
                    database.close()
                }
            }

            val item = ItemRef("notes", "n1")
            val edit = QueuedEdit("e1", "ann", item, EditKind.UPDATE, "{}", Instant.fromEpochMilliseconds(1))
            withStore { store ->
                store.add(edit)
                store.saveRepair(Repair("ann", item, "r1"))
            }
            withStore { store ->
                store.find("e1") shouldBe edit
                store.repairs("ann") shouldBe [Repair("ann", item, "r1")]
            }
        }
    })
