package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncPayload
import kotlinx.coroutines.yield
import kotlinx.serialization.Serializable

@Serializable
internal data class Note(
    override val id: String,
    override val revision: Long = 0,
    val text: String = "",
    override val deletedAt: Long? = null,
) : SyncPayload

/** A table in memory. Every row is kept under its owner and id. */
internal class MemoryTable(
    initial: Map<String, List<Note>> = emptyMap(),
) : SourceTable<Note> {
    var rows: Map<Pair<String, String>, Note> =
        initial.flatMap { [owner, notes] -> notes.map { (owner to it.id) to it } }.toMap()

    /** How many rows were asked for, each time. */
    val limits = mutableListOf<Int>()

    /** What it throws instead of answering, if anything. */
    var trouble: Exception? = null

    /** What it throws after it has stored a row, if anything: this is what a transaction has to undo. */
    var saveTrouble: Exception? = null

    private fun of(owner: String): List<Note> {
        trouble?.let { throw it }
        return rows.filterKeys { it.first == owner }.values.toList()
    }

    override fun above(
        owner: String,
        since: Long,
        limit: Int,
    ): List<Note> {
        limits += limit
        return of(owner).filter { it.revision > since }.sortedBy { it.revision }.take(limit)
    }

    override fun read(
        owner: String,
        ids: List<String>,
    ): List<Note> = of(owner).filter { it.id in ids }

    override fun revisions(
        owner: String,
        upTo: Long,
    ): Map<String, Long> =
        of(owner).filter { it.deletedAt == null && it.revision <= upTo }.associate { it.id to it.revision }

    override fun save(
        owner: String,
        row: Note,
    ) {
        rows = rows + ((owner to row.id) to row)
        saveTrouble?.let { throw it }
    }

    override fun forgetDeleted(before: Long): Map<String, Long> {
        val [old, kept] = rows.entries.partition { [_, row] -> row.deletedAt.let { it != null && it < before } }
        rows = kept.associate { it.toPair() }
        saveTrouble?.let { throw it }
        return old.groupBy({ it.key.first }, { it.value.revision }).mapValues { [_, revisions] -> revisions.max() }
    }

    override fun stamped(
        row: Note,
        revision: Long,
        deletedAt: Long?,
    ): Note = row.copy(revision = revision, deletedAt = deletedAt, text = if (deletedAt == null) row.text else "")
}

/**
 * A store in memory, whose transactions also cover [tables]. Like a real database it makes callers wait, and it fails a
 * second write begun during the first, which would otherwise undo or mix up the work of both.
 */
internal class MemoryStore(
    private val tables: List<MemoryTable>,
) : ServerStore {
    private data class State(
        val revision: Long = 0,
        val edits: Map<Pair<String, String>, Long> = emptyMap(),
        val forgotten: Map<Pair<String, String>, Long> = emptyMap(),
        val history: String? = null,
    )

    private var state = State()
    private var isWriting = false
    private var isOpen = false

    val revision: Long get() = state.revision

    /** Runs when a write is over, but its caller doesn't know yet: a real database takes time to answer. */
    var onSaved: suspend () -> Unit = { yield() }

    override suspend fun <R> read(block: () -> R): R {
        yield()
        return block()
    }

    override suspend fun <R> write(block: () -> R): R {
        check(!isWriting) { "Two writes at once" }
        isWriting = true
        try {
            yield()
            val result = allOrNothing(block)
            onSaved()
            return result
        } finally {
            isWriting = false
        }
    }

    private fun <R> allOrNothing(block: () -> R): R {
        val before = state to tables.map { it.rows }
        var isDone = false
        isOpen = true
        try {
            return block().also { isDone = true }
        } finally {
            isOpen = false
            if (!isDone) {
                state = before.first
                tables.zip(before.second).forEach { [table, rows] -> table.rows = rows }
            }
        }
    }

    private fun change(change: State.() -> State) {
        check(isOpen) { "Not in a write" }
        state = state.change()
    }

    override fun nextRevision(): Long {
        change { copy(revision = revision + 1) }
        return revision
    }

    override fun isRemembered(
        owner: String,
        editId: String,
    ): Boolean = owner to editId in state.edits

    override fun remember(
        owner: String,
        editId: String,
        at: Long,
    ) = change { copy(edits = edits + ((owner to editId) to at)) }

    override fun forgetEdits(before: Long) = change { copy(edits = edits.filterValues { it >= before }) }

    override fun forgottenUpTo(owner: String): Map<String, Long> =
        state.forgotten.filterKeys { it.first == owner }.mapKeys { it.key.second }

    override fun saveForgottenUpTo(
        owner: String,
        domain: String,
        revision: Long,
    ) = change { copy(forgotten = forgotten + ((owner to domain) to revision)) }

    override fun history(): String? = state.history

    override fun saveHistory(name: String) = change { copy(history = name) }
}
