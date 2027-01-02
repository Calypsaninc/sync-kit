package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncEvent
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days

/**
 * Takes the edits that devices send, and every other change to a synced row. A change made past it gets no revision, and
 * devices don't hear of it.
 *
 * - An edit counts once. If it comes again because the answer was lost, it is accepted again and nothing changes.
 * - A refused edit is not remembered. If it comes again, it is judged afresh.
 * - Edits take turns, and each is saved and told to [LiveUpdates] before the next gets its revision. So revisions become
 *   visible in order, and go out in order.
 * - A person only changes their own rows. Somebody else's row is one that isn't there.
 * - What was deleted stays deleted.
 *
 * Have one of these for a database, in one process: the turns are kept here. If something is thrown, nothing of the edit
 * remains.
 *
 * As in [SyncAnswers], the owner is the person who is signed in, never somebody the device names.
 */
class SyncEdits(
    private val store: ServerStore,
    private val clock: Clock,
    private val live: LiveUpdates,
) {
    private val turns = Mutex()

    /**
     * Saves what [edit] makes of [owner]'s row [itemId], under the next revision. [edit] gets the row as it is now, or
     * null if there is none:
     *
     * - To add a row and leave one that is there alone, give the current one back.
     * - To change only a row that is there, answer null with [SyncError.NotFound].
     *
     * It has to give a changed row as a new one. Changing the current one in place would look like no change at all.
     *
     * The revision and `deletedAt` of the row it gives don't matter. A row that is as it was gets no new revision. A
     * deleted one is refused with [SyncError.Deleted], without asking [edit].
     *
     * [edit] runs inside the transaction. It may read other tables, but must not save anything.
     */
    suspend fun <T : SyncPayload> change(
        owner: String,
        editId: String,
        domain: ServedDomain<T>,
        itemId: String,
        edit: (current: T?) -> SyncResult<T>,
    ): SyncResult<Unit> =
        once(owner, editId) {
            val current = domain.table.find(owner, itemId)
            if (current?.deletedAt != null) {
                return@once Taken(SyncResult.Failure(SyncError.Deleted(domain.key.name, itemId)))
            }
            when (val result = edit(current)) {
                is SyncResult.Failure -> {
                    Taken(result)
                }

                is SyncResult.Success -> {
                    val row = result.value
                    val isAsItWas = current != null && domain.table.stamped(row, current.revision, null) == current
                    if (isAsItWas) {
                        NOTHING_CHANGED
                    } else {
                        val saved = domain.table.saveNext(owner = owner, itemId = itemId, row = row, deletedAt = null)
                        Taken(ACCEPTED, live.frameOf(domain, eventOf(saved, isNew = current == null, editId = editId)))
                    }
                }
            }
        }

    /**
     * Deletes [owner]'s row [itemId]. It stays as a deleted row under the next revision, which is how devices learn of it.
     * If it is deleted already, or was never there, that is accepted and nothing changes.
     */
    suspend fun <T : SyncPayload> delete(
        owner: String,
        editId: String,
        domain: ServedDomain<T>,
        itemId: String,
    ): SyncResult<Unit> =
        once(owner, editId) {
            val current = domain.table.find(owner, itemId)
            if (current == null || current.deletedAt != null) return@once NOTHING_CHANGED
            val now = now()
            val saved = domain.table.saveNext(owner = owner, itemId = itemId, row = current, deletedAt = now)
            val event = SyncEvent.Deleted(id = itemId, revision = saved.revision, occurredAt = now, clientOpId = editId)
            Taken(ACCEPTED, live.frameOf(domain, event))
        }

    /**
     * Removes the rows of [domains] that were deleted longer ago than [after], and forgets the edits accepted before that.
     * Call it about once a day, with all the domains there are.
     *
     * A device that was away for longer reads the domains concerned again, because it can't be told what was deleted. An
     * edit that such a device sends can bring a forgotten row back, if the app adds what isn't there.
     */
    suspend fun forgetDeleted(
        domains: List<ServedDomain<*>>,
        after: Duration = 90.days,
    ) {
        val before = now() - after.inWholeMilliseconds
        for (domain in domains) {
            inTurn {
                for ([owner, revision] in domain.table.forgetDeleted(before)) {
                    val name = domain.key.name
                    // Deleted later doesn't always mean a higher revision: the clock may have been put back.
                    if (revision > (store.forgottenUpTo(owner)[name] ?: 0)) {
                        store.saveForgottenUpTo(owner, name, revision)
                    }
                }
            }
        }
        inTurn { store.forgetEdits(before) }
    }

    /**
     * Ends the restoring of a backup, before any device is answered: revisions given out since the backup will be given
     * out again, for other changes. Under the new [name] devices notice, and read everything again. What they have that
     * the backup doesn't is then gone, except for edits that were never sent.
     *
     * The [name] must never have been used before, not even after the backup was made, so take a random one.
     */
    suspend fun startNewHistory(name: String) {
        try {
            inTurn {
                require(store.history() != name) { "The history is called $name already" }
                store.saveHistory(name)
            }
        } finally {
            // Even if something went wrong: it may have been saved after all.
            live.askEverybodyToLook()
        }
    }

    private suspend fun inTurn(block: () -> Unit) = turns.withLock { store.write(block) }

    /** What became of an edit: the [answer] to it, and what to tell devices if it changed something. */
    private data class Taken(
        val answer: SyncResult<Unit>,
        val news: SyncFrame? = null,
    )

    /**
     * Waits for its turn, then runs [take] and remembers the edit in one transaction, unless it was accepted before. The
     * turn lasts until devices have been told.
     */
    private suspend fun once(
        owner: String,
        editId: String,
        take: () -> Taken,
    ): SyncResult<Unit> =
        turns.withLock {
            var taken: Taken? = null
            try {
                taken =
                    store.write {
                        if (store.isRemembered(owner, editId)) {
                            NOTHING_CHANGED
                        } else {
                            take().also {
                                if (it.answer is SyncResult.Success) store.remember(owner, editId, now())
                            }
                        }
                    }
            } finally {
                // Broken off at the last moment it may have been saved after all, with nobody left to say what it was.
                if (taken == null) live.askToLook(owner)
            }
            taken.news?.let { live.tell(owner, it) }
            taken.answer
        }

    private fun <T : SyncPayload> eventOf(
        saved: T,
        isNew: Boolean,
        editId: String,
    ): SyncEvent<T> {
        val now = now()
        return if (isNew) {
            SyncEvent.Created(
                id = saved.id,
                revision = saved.revision,
                occurredAt = now,
                clientOpId = editId,
                payload = saved,
            )
        } else {
            SyncEvent.Updated(
                id = saved.id,
                revision = saved.revision,
                occurredAt = now,
                clientOpId = editId,
                payload = saved,
            )
        }
    }

    private fun now(): Long = clock.now().toEpochMilliseconds()

    private fun <T : SyncPayload> SourceTable<T>.find(
        owner: String,
        itemId: String,
    ): T? = read(owner, [itemId]).firstOrNull()

    private fun <T : SyncPayload> SourceTable<T>.saveNext(
        owner: String,
        itemId: String,
        row: T,
        deletedAt: Long?,
    ): T {
        val revision = store.nextRevision()
        val next = stamped(row, revision, deletedAt)
        check(next.id == itemId) { "An edit of $itemId gave the row ${next.id}" }
        check(next.revision == revision && next.deletedAt == deletedAt) { "The table did not stamp the row $itemId" }
        save(owner, next)
        return next
    }

    private companion object {
        val ACCEPTED = SyncResult.Success(Unit)
        val NOTHING_CHANGED = Taken(ACCEPTED)
    }
}
