package com.calypsan.synckit.client.room

import androidx.room3.Dao
import androidx.room3.Insert
import androidx.room3.OnConflictStrategy
import androidx.room3.Query

/**
 * The queries behind [RoomProgressStore]. Return it from your `@Database` and hand it to the store; there is no need to
 * call it yourself.
 */
@Dao
interface ProgressDao {
    @Query("SELECT * FROM sync_progress WHERE owner = :owner AND domain = :domain")
    suspend fun progress(
        owner: String,
        domain: String,
    ): ProgressRow?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun saveProgress(row: ProgressRow)

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun savePassedOver(row: PassedOverRow)

    @Query("SELECT * FROM sync_passed_over WHERE owner = :owner AND domain = :domain")
    suspend fun passedOver(
        owner: String,
        domain: String,
    ): List<PassedOverRow>

    @Query(
        "DELETE FROM sync_passed_over " +
            "WHERE owner = :owner AND domain = :domain AND hasItemId = :hasItemId AND itemId = :itemId",
    )
    suspend fun deletePassedOver(
        owner: String,
        domain: String,
        hasItemId: Boolean,
        itemId: String,
    )
}
