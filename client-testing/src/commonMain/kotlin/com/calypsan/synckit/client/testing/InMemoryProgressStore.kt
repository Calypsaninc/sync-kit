package com.calypsan.synckit.client.testing

import com.calypsan.synckit.client.PassedOver
import com.calypsan.synckit.client.ProgressStore
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * A [ProgressStore] for tests. It behaves like a database with one connection, transactions included. Don't use one
 * transaction from several coroutines at once.
 */
class InMemoryProgressStore : ProgressStore {
    private data class Contents(
        val cursors: Map<Pair<String, String>, Long> = emptyMap(),
        val passedOver: Map<Triple<String, String, String?>, PassedOver> = emptyMap(),
    )

    private class InTransaction(
        val store: InMemoryProgressStore,
    ) : AbstractCoroutineContextElement(InTransaction) {
        companion object Key : CoroutineContext.Key<InTransaction>
    }

    private val connection = Mutex()
    private var contents = Contents()

    override suspend fun <R> inTransaction(block: suspend () -> R): R {
        if (currentCoroutineContext()[InTransaction]?.store === this) return undoneIfItFails(block)
        return connection.withLock { withContext(InTransaction(this)) { undoneIfItFails(block) } }
    }

    private suspend fun <R> undoneIfItFails(block: suspend () -> R): R {
        val before = contents
        var isDone = false
        try {
            return block().also { isDone = true }
        } finally {
            if (!isDone) contents = before
        }
    }

    override suspend fun cursor(
        owner: String,
        domain: String,
    ): Long = inTransaction { contents.cursors[owner to domain] ?: 0 }

    override suspend fun saveCursor(
        owner: String,
        domain: String,
        cursor: Long,
    ) {
        inTransaction { contents = contents.copy(cursors = contents.cursors + ((owner to domain) to cursor)) }
    }

    override suspend fun savePassedOver(row: PassedOver) {
        val key = Triple(row.owner, row.domain, row.itemId)
        inTransaction { contents = contents.copy(passedOver = contents.passedOver + (key to row)) }
    }

    override suspend fun passedOver(
        owner: String,
        domain: String,
    ): List<PassedOver> =
        inTransaction { contents.passedOver.values.filter { it.owner == owner && it.domain == domain } }

    override suspend fun deletePassedOver(
        owner: String,
        domain: String,
        itemId: String?,
    ) {
        inTransaction {
            contents = contents.copy(passedOver = contents.passedOver - Triple(owner, domain, itemId))
        }
    }
}
