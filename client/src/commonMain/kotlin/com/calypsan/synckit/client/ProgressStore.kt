package com.calypsan.synckit.client

/**
 * Where a [SyncClient] keeps how far each person's copy has come, and what it had to pass over. It only stores: every rule
 * is the client's.
 *
 * It has to live in the app's own database, so that rows and the progress they stand for are saved in one transaction.
 * The `client-testing` module holds the tests an implementation must pass.
 */
interface ProgressStore {
    /**
     * Runs [block] in one transaction, joining the one already open if there is one. If [block] throws, nothing it wrote
     * remains, here or in the app's own tables, and a transaction it had joined can go on.
     */
    suspend fun <R> inTransaction(block: suspend () -> R): R

    /** The revision up to which [owner] has everything in [domain]; 0 if nothing was ever saved. */
    suspend fun cursor(
        owner: String,
        domain: String,
    ): Long

    suspend fun saveCursor(
        owner: String,
        domain: String,
        cursor: Long,
    )

    /** Stores [row] in place of any other for the same owner, domain and item. */
    suspend fun savePassedOver(row: PassedOver)

    suspend fun passedOver(
        owner: String,
        domain: String,
    ): List<PassedOver>

    /** Forgets what was passed over for exactly this [itemId]; null is the one without an id. */
    suspend fun deletePassedOver(
        owner: String,
        domain: String,
        itemId: String?,
    )
}

/** A row the server sent and this version of the app could not read or save. The device keeps what it had. */
data class PassedOver(
    val owner: String,
    val domain: String,
    /** The row's id; null if even that could not be read, so that any row of the domain may be meant. */
    val itemId: String?,
    /** The version of the app that failed. Another may do better. */
    val appVersion: String,
    /** The kind of error, for logs. Never its message, which may quote what somebody wrote. */
    val error: String,
)
