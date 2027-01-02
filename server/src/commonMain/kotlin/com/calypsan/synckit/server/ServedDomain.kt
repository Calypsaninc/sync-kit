package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncPayload

/**
 * One kind of thing devices keep a copy of, and where the server has it.
 *
 * Not a data class: a domain is declared once, and `copy()` would pair a key with the wrong table.
 */
@Suppress("UseDataClass")
class ServedDomain<T : SyncPayload>(
    val key: SyncDomainKey<T>,
    val table: SourceTable<T>,
)

/**
 * The app's own table for one [ServedDomain]. Every row belongs to one person, its owner.
 *
 * Its functions are only called inside [ServerStore.read] or [ServerStore.write], and take part in that transaction. None
 * of them can wait for anything else, so a transaction is never held open for the network, or left for another thread.
 *
 * Revisions have to become visible in order: once a row can be read, no row of the same owner may appear with a lower one.
 * A device that has seen the higher one never asks for it. So a write has to be complete before the next takes its revision.
 *
 * The owner is who asks, as the app's login has it. Never give a row of anybody else, not even if its id is asked for.
 */
interface SourceTable<T : SyncPayload> {
    /**
     * The first [limit] of [owner]'s rows with a revision above [since], lowest first. Deleted ones are included: this is
     * how devices learn that they are gone.
     */
    fun above(
        owner: String,
        since: Long,
        limit: Int,
    ): List<T>

    /** Those of [owner]'s rows that have one of these [ids], in any order, deleted ones included. */
    fun read(
        owner: String,
        ids: List<String>,
    ): List<T>

    /** The id and revision of each of [owner]'s rows with a revision up to [upTo], except deleted ones. */
    fun revisions(
        owner: String,
        upTo: Long,
    ): Map<String, Long>

    /**
     * Stores [row] as [owner]'s, in place of their row with the same id if there is one. Somebody else's row with that id
     * is another row and stays as it is, so the table's key is the owner together with the id.
     *
     * Only [SyncEdits] calls it, inside [ServerStore.write].
     */
    fun save(
        owner: String,
        row: T,
    )

    /**
     * Removes the rows, whoever owns them, whose `deletedAt` is below [before], and gives for each owner the highest
     * revision among those removed.
     *
     * Only [SyncEdits] calls it, inside [ServerStore.write].
     */
    fun forgetDeleted(before: Long): Map<String, Long>

    /**
     * [row] with this [revision] and [deletedAt], and otherwise the same. With a [deletedAt] it may come without its
     * content, which no device needs any more.
     */
    fun stamped(
        row: T,
        revision: Long,
        deletedAt: Long?,
    ): T
}
