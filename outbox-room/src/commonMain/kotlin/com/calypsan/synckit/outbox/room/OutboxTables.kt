package com.calypsan.synckit.outbox.room

import androidx.room3.Entity
import androidx.room3.Index
import androidx.room3.PrimaryKey

/**
 * One queued edit, as stored. List it in your `@Database`, together with [RepairRow].
 *
 * The table is part of your database, so changing it takes a migration in your app. A release of the kit that needs one
 * says so.
 */
@Entity(
    tableName = "outbox_edit",
    indices = [Index("owner", "state", "queuedAt"), Index("owner", "channel", "itemId")],
)
data class QueuedEditRow(
    @PrimaryKey val id: String,
    val owner: String,
    val channel: String,
    val itemId: String,
    val kind: String,
    val payload: String,
    val queuedAt: Long,
    val state: String,
    val failures: Int,
    val lastTriedAt: Long?,
    val lastError: String?,
    val mayHaveLanded: Boolean,
    /** A JSON list of ids. */
    val waitsFor: String,
)

/** One repair owed, as stored. An item has at most one. */
@Entity(tableName = "outbox_repair", primaryKeys = ["owner", "channel", "itemId"])
data class RepairRow(
    val owner: String,
    val channel: String,
    val itemId: String,
    val requestId: String,
)
