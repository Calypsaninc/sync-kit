package com.calypsan.synckit.server

/**
 * What the server has to remember besides the rows. It only stores: every rule is in [SyncEdits].
 *
 * It has to live in the same database as the app's own tables, so that a change, its number and the edit it came from are
 * saved together or not at all. Everything but [read] and [write] is only called inside one of these.
 *
 * Times are in milliseconds since 1970.
 */
interface ServerStore {
    /**
     * Runs [block], which only reads, and shows it the database as it was at one moment, here and in the app's own tables.
     * It may be called at any time, also during a [write]. Whether it then waits is up to the store.
     */
    suspend fun <R> read(block: () -> R): R

    /**
     * Runs [block] in one transaction. If [block] throws, nothing it wrote remains, here or in the app's own tables. Only
     * one runs at a time: [SyncEdits] sees to that for its own.
     */
    suspend fun <R> write(block: () -> R): R

    /** Moves the counter on by one and gives its new value. There is one counter for everybody and every domain. */
    fun nextRevision(): Long

    /** Whether [remember] was called for this edit of [owner]'s. */
    fun isRemembered(
        owner: String,
        editId: String,
    ): Boolean

    /** Remembers that this edit of [owner]'s was accepted [at] this time. Another person's edit with the same id is another. */
    fun remember(
        owner: String,
        editId: String,
        at: Long,
    )

    /** Forgets the edits accepted before this time. */
    fun forgetEdits(before: Long)

    /** For each domain the revision last given to [saveForgottenUpTo] for [owner], if there is one. */
    fun forgottenUpTo(owner: String): Map<String, Long>

    fun saveForgottenUpTo(
        owner: String,
        domain: String,
        revision: Long,
    )

    /** The name last given to [saveHistory], or null if there is none. */
    fun history(): String?

    fun saveHistory(name: String)
}
