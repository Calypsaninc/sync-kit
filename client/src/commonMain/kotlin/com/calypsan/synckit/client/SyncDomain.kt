package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.outbox.ItemRef

/**
 * One kind of thing the server has and the device keeps a copy of, such as an app's notes.
 *
 * Not a data class: a domain is declared once, and `copy()` would pair a key with the wrong table.
 */
@Suppress("UseDataClass")
class SyncDomain<T : SyncPayload>(
    val key: SyncDomainKey<T>,
    /** Where the device keeps its copy. */
    val table: MirrorTable<T>,
    /**
     * The items whose edits change the row with this id. While one of them is unsent, the row is left alone. Normally
     * that is the item of the same id on the channel of the same name.
     */
    val editsOf: (id: String) -> Set<ItemRef> = { id -> setOf(ItemRef(key.name, id)) },
)

/**
 * The app's own table for one [SyncDomain]. It only reads and writes: whether a row may be written is decided before it is
 * asked.
 *
 * Every function runs inside a transaction of the [ProgressStore], so the table has to be in the same database.
 */
interface MirrorTable<T : SyncPayload> {
    /**
     * Stores [row] in place of the one with the same id. A row that can't be stored is noted and passed over, so don't
     * make this depend on a row of another table: that one may not have arrived yet.
     */
    suspend fun save(row: T)

    /** Removes the row with this [id], and no other. Does nothing if it isn't here. */
    suspend fun remove(id: String)

    /** The revision of the row with this [id]: 0 if the server has not confirmed it yet, null if it isn't here. */
    suspend fun revisionOf(id: String): Long?

    /** Every row that is here, by id, with its revision as in [revisionOf]. */
    suspend fun revisions(): Map<String, Long>
}
