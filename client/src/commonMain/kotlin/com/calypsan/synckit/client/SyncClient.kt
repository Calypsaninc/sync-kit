package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.CompositeDecoder
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull

/**
 * Brings the server's changes to the device, without undoing what the person has not sent yet.
 *
 * - A page of rows and the cursor behind it are saved in one transaction. The cursor means that everything up to there was
 *   saved, left alone for a reason below, or noted as [PassedOver].
 * - A row this version of the app can't read or save is noted, and the rest goes on.
 * - An older revision never replaces a newer one.
 * - A row with an unsent edit is left alone, deletes included. The outbox asks for it to be read again once the edit is
 *   over.
 * - A row is removed for being absent only after everything was read, and never together with others that belong to it.
 *
 * Bring one domain up to date at a time: nothing here waits for another call to finish.
 */
class SyncClient(
    private val server: SyncServer,
    private val store: ProgressStore,
    private val outbox: Outbox,
    private val json: Json,
    /** The version of the app, noted with each row it has to pass over. */
    private val appVersion: String,
    /** How many rows to ask for at once. */
    private val pageSize: Int = 100,
) {
    /**
     * Brings [person]'s copy of [domain] up to date with everything that changed since the last time. If it fails halfway,
     * the pages that arrived are kept, and the next call goes on from there.
     */
    suspend fun <T : SyncPayload> catchUp(
        person: String,
        domain: SyncDomain<T>,
    ): SyncResult<Unit> {
        val name = domain.key.name
        val result =
            forEachPage(name, since = store.cursor(person, name)) { rows, cursor ->
                store.inTransaction {
                    for (row in rows) {
                        val _ = take(person, domain, row)
                    }
                    store.saveCursor(person, name, cursor)
                }
            }
        return result.withoutValue()
    }

    /**
     * Reads all of [domain] again from the beginning, and then removes the rows the server no longer has. Those it never
     * confirmed stay, and so do those with an unsent edit.
     *
     * If it fails halfway, nothing is removed and the cursor stays where it was. The next call starts over.
     */
    suspend fun <T : SyncPayload> readAll(
        person: String,
        domain: SyncDomain<T>,
    ): SyncResult<Unit> {
        val name = domain.key.name
        // Only what was here before the first question can be missing from the answers.
        val before = store.inTransaction { domain.table.revisions() }
        val arrived = mutableSetOf<String?>()
        val result =
            forEachPage(name, since = 0) { rows, _ ->
                store.inTransaction { rows.mapTo(arrived) { take(person, domain, it) } }
            }
        if (result is SyncResult.Success) {
            store.inTransaction {
                // A row without a readable id could be any of those that seem to be missing.
                if (null !in arrived) {
                    removeMissing(person, domain, before.filterKeys { it !in arrived })
                    store.deletePassedOver(person, name, itemId = null)
                }
                store.saveCursor(person, name, result.value)
            }
        }
        return result.withoutValue()
    }

    /**
     * Asks for everything in [domain] above [since], and gives [onPage] each page's rows and the cursor behind them.
     * Returns the last cursor.
     */
    private suspend fun forEachPage(
        domain: String,
        since: Long,
        onPage: suspend (rows: List<String>, cursor: Long) -> Unit,
    ): SyncResult<Long> {
        var cursor = since
        while (true) {
            val page =
                when (val answer = server.pull(domain, cursor, pageSize)) {
                    is SyncResult.Failure -> return answer
                    is SyncResult.Success -> answer.value
                }
            if (!page.leadsOnFrom(cursor)) return SyncResult.Failure(PageLeadsNowhere)
            cursor = page.nextCursor ?: cursor
            onPage(page.items, cursor)
            if (!page.hasMore) return SyncResult.Success(cursor)
        }
    }

    /** Brings one row to the device, unless what is there has to stay. Returns the row's id, or null if it can't be read. */
    private suspend fun <T : SyncPayload> take(
        person: String,
        domain: SyncDomain<T>,
        text: String,
    ): String? {
        val row =
            try {
                json.decodeFromString(domain.key.serializer, text)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val id = idIn(text, domain.key.serializer.descriptor)
                passOver(person = person, domain = domain, id = id, cause = e)
                return id
            }
        val isOld = (domain.table.revisionOf(row.id) ?: 0) > row.revision
        if (!isOld && !hasUnsentEdit(person, domain, row.id)) {
            write(person, domain, row.id) {
                if (row.deletedAt == null) domain.table.save(row) else domain.table.remove(row.id)
            }
        }
        return row.id
    }

    /** Removes those of [missing], ids with the revision they had, that are still as they were. */
    private suspend fun removeMissing(
        person: String,
        domain: SyncDomain<*>,
        missing: Map<String, Long>,
    ) {
        for ([id, revision] in missing) {
            val isConfirmed = revision > 0
            if (isConfirmed && domain.table.revisionOf(id) == revision && !hasUnsentEdit(person, domain, id)) {
                write(person, domain, id) { domain.table.remove(id) }
            }
        }
    }

    private suspend fun hasUnsentEdit(
        person: String,
        domain: SyncDomain<*>,
        id: String,
    ): Boolean = domain.editsOf(id).any { outbox.isWaiting(person, it) }

    /** Runs [change] on the row called [id]. If that fails, whatever it wrote is undone and the row is noted. */
    private suspend fun write(
        person: String,
        domain: SyncDomain<*>,
        id: String,
        change: suspend () -> Unit,
    ) {
        try {
            store.inTransaction { change() }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            passOver(person = person, domain = domain, id = id, cause = e)
            return
        }
        store.deletePassedOver(person, domain.key.name, id)
    }

    private suspend fun passOver(
        person: String,
        domain: SyncDomain<*>,
        id: String?,
        cause: Exception,
    ) = store.savePassedOver(
        PassedOver(
            owner = person,
            domain = domain.key.name,
            itemId = id,
            appVersion = appVersion,
            error = cause::class.simpleName ?: "Exception",
        ),
    )

    /**
     * The id in a row that can't be read as a whole. Null if rows of this [form] don't send their id, because whatever is
     * called that is then something else.
     */
    private fun idIn(
        text: String,
        form: SerialDescriptor,
    ): String? {
        if (form.getElementIndex("id") == CompositeDecoder.UNKNOWN_NAME) return null
        val element =
            try {
                json.parseToJsonElement(text)
            } catch (_: Exception) {
                return null
            }
        return ((element as? JsonObject)?.get("id") as? JsonPrimitive)?.contentOrNull
    }

    /** A server that says there is more but never moves on would be asked forever. */
    private object PageLeadsNowhere : SyncFailure {
        override val code: String get() = "SYNC_PAGE_LEADS_NOWHERE"
        override val meaning: FailureMeaning get() = FailureMeaning.UNREADABLE_ANSWER
    }
}

/** Whether this page ends above [cursor], or is the empty last one. */
private fun SyncPage.leadsOnFrom(cursor: Long): Boolean {
    val next = nextCursor ?: return !hasMore && items.isEmpty()
    return next > cursor
}

private fun SyncResult<*>.withoutValue(): SyncResult<Unit> =
    when (this) {
        is SyncResult.Failure -> this
        is SyncResult.Success -> SyncResult.Success(Unit)
    }
