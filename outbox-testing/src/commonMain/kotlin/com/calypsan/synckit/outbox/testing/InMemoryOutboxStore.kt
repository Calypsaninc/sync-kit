package com.calypsan.synckit.outbox.testing

import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.Repair
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/** An [OutboxStore] for tests. It behaves like a database with one connection, transactions included. */
class InMemoryOutboxStore : OutboxStore {
    private data class Contents(
        val edits: Map<String, QueuedEdit> = emptyMap(),
        val repairs: Map<Pair<String, ItemRef>, Repair> = emptyMap(),
    )

    private class InTransaction(
        val store: InMemoryOutboxStore,
    ) : AbstractCoroutineContextElement(InTransaction) {
        companion object Key : CoroutineContext.Key<InTransaction>
    }

    private val connection = Mutex()
    private val committed = MutableStateFlow(Contents())
    private var open = Contents()

    // Coroutines started inside a transaction share it, and may run at the same time.
    private val openContents = Mutex()

    override suspend fun <R> inTransaction(block: suspend () -> R): R {
        if (currentCoroutineContext()[InTransaction]?.store === this) return joined(block)
        return connection.withLock {
            open = committed.value
            val result = withContext(InTransaction(this)) { block() }
            committed.value = open
            result
        }
    }

    /**
     * Runs [block] inside the open transaction. If it throws, everything written since it began is undone,
     * as a SQLite savepoint does: what another coroutine wrote in the same transaction meanwhile is undone too.
     */
    private suspend fun <R> joined(block: suspend () -> R): R {
        val before = openContents.withLock { open }
        var isDone = false
        try {
            return block().also { isDone = true }
        } finally {
            if (!isDone) withContext(NonCancellable) { openContents.withLock { open = before } }
        }
    }

    private suspend fun write(change: (Contents) -> Contents) =
        inTransaction { openContents.withLock { open = change(open) } }

    private suspend fun <R> read(query: (Contents) -> R): R = inTransaction { openContents.withLock { query(open) } }

    override suspend fun add(edit: QueuedEdit) {
        write { contents ->
            require(edit.id !in contents.edits) { "There is already an edit ${edit.id}" }
            contents.copy(edits = contents.edits + (edit.id to edit))
        }
    }

    override suspend fun update(edit: QueuedEdit) {
        write { if (edit.id in it.edits) it.copy(edits = it.edits + (edit.id to edit)) else it }
    }

    override suspend fun delete(editId: String) {
        write { it.copy(edits = it.edits - editId) }
    }

    override suspend fun find(editId: String): QueuedEdit? = read { it.edits[editId] }

    override suspend fun edits(
        owner: String,
        state: EditState,
    ): List<QueuedEdit> = read { it.ordered { edit -> edit.owner == owner && edit.state == state } }

    override suspend fun editsOf(
        owner: String,
        item: ItemRef,
    ): List<QueuedEdit> = read { it.ordered { edit -> edit.owner == owner && edit.item == item } }

    override fun watch(
        owner: String,
        states: Set<EditState>,
    ): Flow<List<QueuedEdit>> =
        committed
            .map { it.ordered { edit -> edit.owner == owner && edit.state in states } }
            .distinctUntilChanged()

    private fun Contents.ordered(matches: (QueuedEdit) -> Boolean): List<QueuedEdit> =
        edits.values.filter(matches).sortedWith(compareBy({ it.queuedAt }, { it.id }))

    override suspend fun saveRepair(repair: Repair) {
        write { it.copy(repairs = it.repairs + ((repair.owner to repair.item) to repair)) }
    }

    override suspend fun repairs(owner: String): List<Repair> =
        read { contents -> contents.repairs.values.filter { it.owner == owner } }

    override suspend fun deleteRepair(repair: Repair) {
        write { contents -> contents.copy(repairs = contents.repairs.filterValues { it != repair }) }
    }

    override suspend fun deleteAllExcept(owner: String) {
        write { contents ->
            Contents(
                edits = contents.edits.filterValues { it.owner == owner },
                repairs = contents.repairs.filterValues { it.owner == owner },
            )
        }
    }
}
