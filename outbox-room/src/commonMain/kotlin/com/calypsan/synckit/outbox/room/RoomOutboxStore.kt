package com.calypsan.synckit.outbox.room

import androidx.room3.RoomDatabase
import androidx.room3.immediateTransaction
import androidx.room3.useWriterConnection
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.Repair
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.serialization.json.Json
import kotlin.time.Instant

/**
 * An [OutboxStore] in the app's own Room database.
 *
 * ```
 * @Database(entities = [Note::class, QueuedEditRow::class, RepairRow::class], version = 1)
 * abstract class AppDatabase : RoomDatabase() {
 *     abstract fun outbox(): OutboxDao
 * }
 *
 * val store = RoomOutboxStore(database, database.outbox())
 * ```
 */
@Suppress("TooManyFunctions") // As many as the interface has.
class RoomOutboxStore(
    private val database: RoomDatabase,
    private val dao: OutboxDao,
) : OutboxStore {
    override suspend fun <R> inTransaction(block: suspend () -> R): R =
        database.useWriterConnection { connection -> connection.immediateTransaction { block() } }

    override suspend fun add(edit: QueuedEdit) {
        dao.add(edit.toRow())
    }

    override suspend fun update(edit: QueuedEdit) {
        dao.update(edit.toRow())
    }

    override suspend fun delete(editId: String) {
        dao.delete(editId)
    }

    override suspend fun find(editId: String): QueuedEdit? = dao.find(editId)?.toEdit()

    override suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit> = dao.edits(owner, state.wire).map { it.toEdit() }

    override suspend fun editsOf(
        owner: String,
        item: ItemRef,
    ): List<QueuedEdit> = dao.editsOf(owner, item.channel, item.id).map { it.toEdit() }

    override fun watch(
        owner: String,
        states: Set<EditState>,
    ): Flow<List<QueuedEdit>> =
        // Room asks again after any change to the table, somebody else's edits included.
        dao.watch(owner, states.map { it.wire }).distinctUntilChanged().map { rows -> rows.map { it.toEdit() } }

    override suspend fun saveRepair(repair: Repair) {
        dao.saveRepair(repair.toRow())
    }

    override suspend fun repairs(owner: String): List<Repair> =
        dao.repairs(owner).map { Repair(it.owner, ItemRef(it.channel, it.itemId), it.requestId) }

    override suspend fun deleteRepair(repair: Repair) {
        dao.deleteRepair(
            owner = repair.owner,
            channel = repair.item.channel,
            itemId = repair.item.id,
            requestId = repair.requestId,
        )
    }

    override suspend fun deleteAllExcept(owner: String) {
        inTransaction {
            dao.deleteEditsExcept(owner)
            dao.deleteRepairsExcept(owner)
        }
    }
}

private fun QueuedEdit.toRow() =
    QueuedEditRow(
        id = id,
        owner = owner,
        channel = item.channel,
        itemId = item.id,
        kind = kind.wire,
        payload = payload,
        queuedAt = queuedAt.toEpochMilliseconds(),
        state = state.wire,
        failures = failures,
        lastTriedAt = lastTriedAt?.toEpochMilliseconds(),
        lastError = lastError,
        mayHaveLanded = mayHaveLanded,
        waitsFor = Json.encodeToString(waitsFor),
    )

private fun Repair.toRow() = RepairRow(owner = owner, channel = item.channel, itemId = item.id, requestId = requestId)

private fun QueuedEditRow.toEdit() =
    QueuedEdit(
        id = id,
        owner = owner,
        item = ItemRef(channel, itemId),
        kind = EditKind.entries.first { it.wire == kind },
        payload = payload,
        queuedAt = Instant.fromEpochMilliseconds(queuedAt),
        state = EditState.entries.first { it.wire == state },
        failures = failures,
        lastTriedAt = lastTriedAt?.let { Instant.fromEpochMilliseconds(it) },
        lastError = lastError,
        mayHaveLanded = mayHaveLanded,
        waitsFor = Json.decodeFromString(waitsFor),
    )
