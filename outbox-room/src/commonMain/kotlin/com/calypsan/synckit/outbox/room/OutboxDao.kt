package com.calypsan.synckit.outbox.room

import androidx.room3.Dao
import androidx.room3.Insert
import androidx.room3.OnConflictStrategy
import androidx.room3.Query
import androidx.room3.Update
import kotlinx.coroutines.flow.Flow

/**
 * The queries behind [RoomOutboxStore]. Return it from your `@Database` and hand it to the store; there is no need to
 * call it yourself.
 */
@Suppress("TooManyFunctions") // As many as the store it serves.
@Dao
interface OutboxDao {
    @Insert
    suspend fun add(edit: QueuedEditRow)

    @Update
    suspend fun update(edit: QueuedEditRow)

    @Query("DELETE FROM outbox_edit WHERE id = :id")
    suspend fun delete(id: String)

    @Query("SELECT * FROM outbox_edit WHERE id = :id")
    suspend fun find(id: String): QueuedEditRow?

    @Query("SELECT * FROM outbox_edit WHERE owner = :owner AND state = :state ORDER BY queuedAt, id")
    suspend fun edits(
        owner: String,
        state: String,
    ): List<QueuedEditRow>

    @Query(
        "SELECT * FROM outbox_edit WHERE owner = :owner AND channel = :channel AND itemId = :itemId ORDER BY queuedAt, id",
    )
    suspend fun editsOf(
        owner: String,
        channel: String,
        itemId: String,
    ): List<QueuedEditRow>

    @Query("SELECT * FROM outbox_edit WHERE owner = :owner AND state IN (:states) ORDER BY queuedAt, id")
    fun watch(
        owner: String,
        states: List<String>,
    ): Flow<List<QueuedEditRow>>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun saveRepair(repair: RepairRow)

    @Query("SELECT * FROM outbox_repair WHERE owner = :owner")
    suspend fun repairs(owner: String): List<RepairRow>

    @Query(
        "DELETE FROM outbox_repair " +
            "WHERE owner = :owner AND channel = :channel AND itemId = :itemId AND requestId = :requestId",
    )
    suspend fun deleteRepair(
        owner: String,
        channel: String,
        itemId: String,
        requestId: String,
    )

    @Query("DELETE FROM outbox_edit WHERE owner <> :owner")
    suspend fun deleteEditsExcept(owner: String)

    @Query("DELETE FROM outbox_repair WHERE owner <> :owner")
    suspend fun deleteRepairsExcept(owner: String)
}
