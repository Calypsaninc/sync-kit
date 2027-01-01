package com.calypsan.synckit.outbox

/** A store that notes which transaction each call was made in, and lets a test act just before a commit or a clean-up. */
internal class RecordingStore(
    private val store: OutboxStore,
) : OutboxStore by store {
    /** Runs when a transaction has done its work and has yet to commit. */
    var beforeCommit: () -> Unit = {}

    /** Runs before everybody else's edits are removed. */
    var beforeCleanUp: suspend (owner: String) -> Unit = {}

    /** Runs before edits are read. */
    var beforeRead: (EditState) -> Unit = {}

    private val calls = mutableListOf<Pair<String, Int>>()
    private var transactions = 0
    private var current = NONE

    /** Whether some transaction made both calls, such as `find e1` and `delete e1`. */
    fun wereTogether(
        one: String,
        other: String,
    ): Boolean =
        calls.any { [call, transaction] -> call == one && transaction != NONE && calls.contains(other to transaction) }

    private fun note(call: String) {
        calls += call to current
    }

    override suspend fun <R> inTransaction(block: suspend () -> R): R =
        store.inTransaction {
            current = ++transactions
            try {
                block().also { beforeCommit() }
            } finally {
                current = NONE
            }
        }

    override suspend fun find(editId: String): QueuedEdit? {
        note("find $editId")
        return store.find(editId)
    }

    override suspend fun update(edit: QueuedEdit) {
        note("${edit.state} ${edit.id}")
        store.update(edit)
    }

    override suspend fun delete(editId: String) {
        note("delete $editId")
        store.delete(editId)
    }

    override suspend fun saveRepair(repair: Repair) {
        note("repair ${repair.item.id}")
        store.saveRepair(repair)
    }

    override suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit> {
        note("read $state")
        beforeRead(state)
        return store.edits(owner, state)
    }

    override suspend fun deleteAllExcept(owner: String) {
        beforeCleanUp(owner)
        store.deleteAllExcept(owner)
    }

    private companion object {
        const val NONE = 0
    }
}
