package com.calypsan.synckit.server

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DigestComputer
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import kotlinx.serialization.json.Json

/**
 * Answers what a device asks to bring its copy up to date. The app offers these functions over its own connection.
 *
 * Each takes the owner first: the person who is signed in, never somebody the device names. An answer only ever has that
 * person's rows, and doesn't tell that there are others.
 */
class SyncAnswers(
    domains: List<ServedDomain<*>>,
    private val store: ServerStore,
    private val json: Json,
    /** The most rows or ids in one answer. Devices ask for 100 at a time unless the app says otherwise. */
    private val mostAtOnce: Int = 500,
) {
    private val domains = domains.associateBy { it.key.name }

    init {
        require(this.domains.size == domains.size) { "Two domains have the same name" }
        // One more is asked of the table than is given, so the highest number there is can't be used.
        require(mostAtOnce in 1..<Int.MAX_VALUE) { "An answer can't have up to $mostAtOnce rows" }
    }

    /** What is new for [owner] above the revision given for each domain. */
    suspend fun changes(
        owner: String,
        cursors: Map<String, Long>,
    ): Changes =
        store.read {
            val changed =
                buildSet {
                    for ([name, cursor] in cursors) {
                        val table = domains[name]?.table ?: continue
                        if (table.above(owner, since = cursor, limit = 1).isNotEmpty()) add(name)
                    }
                }
            Changes(changed, store.history(), store.forgottenUpTo(owner).filterKeys { it in cursors })
        }

    /** The next rows of [owner]'s in [domain] above [since]: [limit] of them, or as many as the server gives at once. */
    suspend fun pull(
        owner: String,
        domain: String,
        since: Long,
        limit: Int,
    ): SyncResult<SyncPage> {
        val served = domains[domain] ?: return unknown(domain)
        return SyncResult.Success(served.page(owner, since, limit.coerceIn(1, mostAtOnce)))
    }

    /**
     * Those of [owner]'s rows in [domain] that have one of these [ids]. One that is left out isn't there, so asking for
     * too many is refused and never cut short.
     */
    suspend fun read(
        owner: String,
        domain: String,
        ids: List<String>,
    ): SyncResult<SyncPage> {
        val served = domains[domain] ?: return unknown(domain)
        if (ids.size > mostAtOnce) {
            return SyncResult.Failure(SyncError.TooManyIds(requested = ids.size, maxIds = mostAtOnce))
        }
        return SyncResult.Success(served.rows(owner, ids))
    }

    /**
     * For each domain the fingerprint of [owner]'s rows up to the revision given for it. A domain the server doesn't have
     * is left out.
     */
    suspend fun digests(
        owner: String,
        cursors: Map<String, Long>,
    ): Map<String, DomainDigest> =
        store.read {
            buildMap {
                for ([name, cursor] in cursors) {
                    val table = domains[name]?.table ?: continue
                    put(name, DigestComputer.compute(cursor, table.revisions(owner, upTo = cursor).toList()))
                }
            }
        }

    private suspend fun <T : SyncPayload> ServedDomain<T>.page(
        owner: String,
        since: Long,
        limit: Int,
    ): SyncPage {
        // One more than is given tells whether there is more.
        val found = store.read { table.above(owner, since, limit + 1) }
        return pageOf(found.take(limit), hasMore = found.size > limit)
    }

    private suspend fun <T : SyncPayload> ServedDomain<T>.rows(
        owner: String,
        ids: List<String>,
    ): SyncPage = pageOf(store.read { table.read(owner, ids) }, hasMore = false)

    private fun <T : SyncPayload> ServedDomain<T>.pageOf(
        rows: List<T>,
        hasMore: Boolean,
    ) = SyncPage(
        domain = key.name,
        items = rows.map { json.encodeToString(key.serializer, it) },
        nextCursor = rows.maxOfOrNull { it.revision },
        hasMore = hasMore,
    )

    private fun unknown(domain: String) = SyncResult.Failure(SyncError.UnknownDomain(domain))
}
