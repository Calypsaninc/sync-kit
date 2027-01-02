package com.calypsan.synckit.client.room

import androidx.room3.RoomDatabase
import androidx.room3.immediateTransaction
import androidx.room3.useWriterConnection
import com.calypsan.synckit.client.PassedOver
import com.calypsan.synckit.client.Progress
import com.calypsan.synckit.client.ProgressStore
import kotlin.time.Instant

/**
 * A [ProgressStore] in the app's own Room database, the one that holds its outbox too.
 *
 * ```
 * @Database(
 *     entities = [Note::class, QueuedEditRow::class, RepairRow::class, ProgressRow::class, PassedOverRow::class],
 *     version = 1,
 * )
 * abstract class AppDatabase : RoomDatabase() {
 *     abstract fun progress(): ProgressDao
 * }
 *
 * val store = RoomProgressStore(database, database.progress())
 * ```
 */
class RoomProgressStore(
    private val database: RoomDatabase,
    private val dao: ProgressDao,
) : ProgressStore {
    override suspend fun <R> inTransaction(block: suspend () -> R): R =
        database.useWriterConnection { connection -> connection.immediateTransaction { block() } }

    override suspend fun progress(
        owner: String,
        domain: String,
    ): Progress? {
        val row = dao.progress(owner, domain) ?: return null
        return Progress(
            cursor = row.cursor,
            history = row.history,
            forgottenUpTo = row.forgottenUpTo,
            checkedAt = row.checkedAt?.let { Instant.fromEpochMilliseconds(it) },
            isInDoubt = row.isInDoubt,
        )
    }

    override suspend fun saveProgress(
        owner: String,
        domain: String,
        progress: Progress,
    ) {
        dao.saveProgress(
            ProgressRow(
                owner = owner,
                domain = domain,
                cursor = progress.cursor,
                history = progress.history,
                forgottenUpTo = progress.forgottenUpTo,
                checkedAt = progress.checkedAt?.toEpochMilliseconds(),
                isInDoubt = progress.isInDoubt,
            ),
        )
    }

    override suspend fun savePassedOver(row: PassedOver) {
        dao.savePassedOver(
            PassedOverRow(
                owner = row.owner,
                domain = row.domain,
                hasItemId = row.itemId != null,
                itemId = row.itemId.orEmpty(),
                appVersion = row.appVersion,
                error = row.error,
            ),
        )
    }

    override suspend fun passedOver(
        owner: String,
        domain: String,
    ): List<PassedOver> =
        dao.passedOver(owner, domain).map { row ->
            PassedOver(
                owner = row.owner,
                domain = row.domain,
                itemId = row.itemId.takeIf { row.hasItemId },
                appVersion = row.appVersion,
                error = row.error,
            )
        }

    override suspend fun deletePassedOver(
        owner: String,
        domain: String,
        itemId: String?,
    ) {
        dao.deletePassedOver(owner = owner, domain = domain, hasItemId = itemId != null, itemId = itemId.orEmpty())
    }
}
