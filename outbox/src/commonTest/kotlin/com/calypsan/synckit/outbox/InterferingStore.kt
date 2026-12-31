package com.calypsan.synckit.outbox

/** A store that lets a test act at the moments where something else could get in between. */
internal class InterferingStore(
    private val store: OutboxStore,
) : OutboxStore by store {
    /** Runs once, after an edit has been looked up outside a transaction. */
    var afterFind: (suspend () -> Unit)? = null

    /** Runs once, after edits in this state have been read outside a transaction. */
    var afterReading: Pair<EditState, suspend () -> Unit>? = null

    /** Runs when a transaction has done its work and has yet to commit. */
    var beforeCommit: () -> Unit = {}

    /** Runs before everybody else's edits are removed. */
    var beforeCleanUp: suspend (owner: String) -> Unit = {}

    private var isInTransaction = false

    override suspend fun <R> inTransaction(block: suspend () -> R): R =
        store.inTransaction {
            isInTransaction = true
            try {
                block().also { beforeCommit() }
            } finally {
                isInTransaction = false
            }
        }

    override suspend fun find(editId: String): QueuedEdit? {
        val found = store.find(editId)
        val act = afterFind
        if (!isInTransaction && act != null) {
            afterFind = null
            act()
        }
        return found
    }

    override suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit> {
        val found = store.edits(owner, state)
        val act = afterReading
        if (!isInTransaction && act?.first == state) {
            afterReading = null
            act.second()
        }
        return found
    }

    override suspend fun deleteAllExcept(owner: String) {
        beforeCleanUp(owner)
        store.deleteAllExcept(owner)
    }
}
