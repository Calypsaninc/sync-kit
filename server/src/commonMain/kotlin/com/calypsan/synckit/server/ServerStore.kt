package com.calypsan.synckit.server

/**
 * What [SyncEdits] has to remember. It only stores: every rule is in [SyncEdits].
 *
 * It has to live in the same database as the app's own tables, so that a change, its number and the edit it came from are
 * saved together or not at all.
 */
interface ServerStore {
    /** Runs [block] in one transaction. If [block] throws, nothing it wrote remains, here or in the app's own tables. */
    suspend fun <R> inTransaction(block: suspend () -> R): R

    /** Moves the counter on by one and gives its new value. There is one counter for everybody and every domain. */
    suspend fun nextRevision(): Long

    /** Whether [remember] was called for this edit of [owner]'s. */
    suspend fun isRemembered(
        owner: String,
        editId: String,
    ): Boolean

    /** Remembers that this edit of [owner]'s was accepted. Another person's edit with the same id is another edit. */
    suspend fun remember(
        owner: String,
        editId: String,
    )
}
