package com.calypsan.synckit.client.room

import androidx.room3.Entity

/**
 * How far one person's copy of one domain has come, as stored. List it in your `@Database`, together with
 * [PassedOverRow].
 *
 * The table is part of your database, so changing it takes a migration in your app. A release of the kit that needs one
 * says so.
 */
@Entity(tableName = "sync_progress", primaryKeys = ["owner", "domain"])
data class ProgressRow(
    val owner: String,
    val domain: String,
    val cursor: Long,
    val history: String?,
    val forgottenUpTo: Long,
    /** In milliseconds since 1970. */
    val checkedAt: Long?,
    val isInDoubt: Boolean,
)

/** One row that was passed over, as stored. */
@Entity(tableName = "sync_passed_over", primaryKeys = ["owner", "domain", "hasItemId", "itemId"])
data class PassedOverRow(
    val owner: String,
    val domain: String,
    /** Whether the id could be read. A key can't hold null, and an empty id is an id too. */
    val hasItemId: Boolean,
    /** Empty if it could not be read. */
    val itemId: String,
    val appVersion: String,
    val error: String,
)
