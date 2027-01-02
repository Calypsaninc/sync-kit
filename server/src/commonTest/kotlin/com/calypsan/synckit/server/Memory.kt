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

    override suspend fun above(
        owner: String,
        since: Long,
        limit: Int,
    ): List<Note> {
        limits += limit
        return of(owner).filter { it.revision > since }.sortedBy { it.revision }.take(limit)
    }

    override suspend fun read(
        owner: String,
        ids: List<String>,
    ): List<Note> = of(owner).filter { it.id in ids }

    override suspend fun revisions(
        owner: String,
        upTo: Long,
    ): Map<String, Long> =
        of(owner).filter { it.deletedAt == null && it.revision <= upTo }.associate { it.id to it.revision }

    override suspend fun save(
        owner: String,
        row: Note,
    ) {
        rows = rows + ((owner to row.id) to row)
        yield()
        saveTrouble?.let { throw it }
    }

    override fun stamped(
        row: Note,
        revision: Long,
        deletedAt: Long?,
    ): Note = row.copy(revision = revision, deletedAt = deletedAt, text = if (deletedAt == null) row.text else "")
}

/**
 * A store in memory, whose transactions also cover [tables]. Like a real database it makes callers wait, and it fails a
 * second transaction begun during the first, which would otherwise undo or mix up the work of both.
 */
internal class MemoryStore(
    private val tables: List<MemoryTable>,
) : ServerStore {
    var revision = 0L
        private set

    private var remembered = emptySet<Pair<String, String>>()
    private var isOpen = false

    override suspend fun <R> inTransaction(block: suspend () -> R): R {
        check(!isOpen) { "Two transactions at once" }
        isOpen = true
        val before = Triple(revision, remembered, tables.map { it.rows })
        var isDone = false
        try {
            return block().also { isDone = true }
        } finally {
            if (!isDone) {
                revision = before.first
                remembered = before.second
                tables.zip(before.third).forEach { [table, rows] -> table.rows = rows }
            }
            isOpen = false
        }
    }

    override suspend fun nextRevision(): Long {
        check(isOpen) { "No transaction" }
        revision += 1
        yield()
        return revision
    }

    override suspend fun isRemembered(
        owner: String,
        editId: String,
    ): Boolean {
        check(isOpen) { "No transaction" }
        yield()
        return owner to editId in remembered
    }

    override suspend fun remember(
        owner: String,
        editId: String,
    ) {
        check(isOpen) { "No transaction" }
        remembered = remembered + (owner to editId)
    }
}
