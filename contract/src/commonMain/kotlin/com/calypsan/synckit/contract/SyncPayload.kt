package com.calypsan.synckit.contract

/**
 * The wire contract every mirrored sync payload satisfies: a stable [id], a monotone
 * [revision], and (via [Tombstoned]) a soft-delete `deletedAt` sentinel. These are the
 * three fields the sync substrate reads generically — identity for envelope matching,
 * revision for staleness guarding, `deletedAt` for tombstone routing — so declaring
 * them once here lets the descriptor default `syncIdOf` to `{ it.id }` and lets the
 * revision guard read `payload.revision` directly, with no per-domain lambda.
 *
 * A junction row keyed by two ids has no single `id` column. It exposes one as a computed `"$a:$b"` property
 * matching the server's envelope id. A computed property is not a primary-constructor parameter, so it is
 * never serialized and implementing this interface leaves the wire format untouched.
 */
interface SyncPayload : Tombstoned {
    /** Stable sync identity — matches the firehose envelope id and the catch-up cursor key. */
    val id: String

    /** Global revision at write time; strictly increases on every server write. */
    val revision: Long
}
