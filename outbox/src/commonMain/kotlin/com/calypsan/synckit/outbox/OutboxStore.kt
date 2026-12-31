package com.calypsan.synckit.outbox

import kotlinx.coroutines.flow.Flow

/**
 * Where an [Outbox] keeps its edits. It only stores: every rule about them is the outbox's. Times come in whole
 * milliseconds.
 *
 * It has to live in the app's own database, so that an edit is saved and queued in one transaction. The `outbox-testing`
 * module holds the tests an implementation must pass.
 */
@Suppress("TooManyFunctions") // One table of edits and one of repairs, which have to share a transaction.
interface OutboxStore {
    /**
     * Runs [block] in one transaction, joining the one already open if there is one. If [block] throws, nothing it wrote
     * remains, here or in the app's own tables.
     */
    suspend fun <R> inTransaction(block: suspend () -> R): R

    /** Stores a new edit. */
    suspend fun add(edit: QueuedEdit)

    /** Replaces the stored edit with the same id. Does nothing if it is gone, so a removed edit never comes back. */
    suspend fun update(edit: QueuedEdit)

    suspend fun delete(editId: String)

    suspend fun find(editId: String): QueuedEdit?

    /** The edits of [owner] in [state], oldest first; edits of the same moment by id. */
    suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit>

    /** Every edit [owner] made to [item], whatever its state, in the same order. */
    suspend fun editsOf(
        owner: String,
        item: ItemRef,
    ): List<QueuedEdit>

    /** The edits of [owner] in any of [states], in the same order, now and after every change. */
    fun watch(
        owner: String,
        states: Set<EditState>,
    ): Flow<List<QueuedEdit>>

    /** Stores [repair] in place of any other for the same owner and item. */
    suspend fun saveRepair(repair: Repair)

    suspend fun repairs(owner: String): List<Repair>

    /** Removes [repair], unless a newer request has taken its place. */
    suspend fun deleteRepair(repair: Repair)

    /** Removes the edits and repairs of everybody but [owner]. */
    suspend fun deleteAllExcept(owner: String)
}
