package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.Repair
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.elementNames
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
 * - A row with an unsent edit is left alone, deletes included. Once the edit is over, the row is left to [readAgain]: a
 *   page may have been on its way since before the server had the edit.
 * - A row is removed for being absent only if the server was asked for it, or for everything, and never together with
 *   others that belong to it.
 * - Something the person made and the server refused stays until the person lets it go.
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
    /** How many rows to ask for at once. The server must be willing to give that many. */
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
                    val left = rowsToLeave(person, domain)
                    for (row in rows) {
                        val _ = take(person = person, domain = domain, text = row, left = left)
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
                store.inTransaction {
                    val left = rowsToLeave(person, domain)
                    rows.mapTo(arrived) { take(person = person, domain = domain, text = it, left = left) }
                }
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
     * Reads single items again: those whose edit is over, and those an earlier version of the app had to pass over.
     * [domains] are all the app has, because a repair that concerns none of them is taken to be done.
     *
     * Trouble with one domain doesn't keep the others from being read. Returns the first failure; what it concerned is
     * read the next time.
     */
    suspend fun readAgain(
        person: String,
        domains: List<SyncDomain<*>>,
    ): SyncResult<Unit> {
        val unsent = outbox.unsentItems(person)
        val due = outbox.repairs(person).filter { it.item !in unsent }.toSet()
        val failures =
            domains.mapNotNull { domain ->
                (readDue(person, domain, due) as? SyncResult.Failure)?.let { domain to it }
            }
        val isDone = { repair: Repair -> failures.all { [domain, _] -> domain.rowsOf(repair.item).isEmpty() } }
        for (repair in due.filter(isDone)) outbox.settle(repair)
        return failures.firstOrNull()?.second ?: SyncResult.Success(Unit)
    }

    /** Reads the rows of [domain] that the repairs in [due] are about, and those an earlier version passed over. */
    private suspend fun <T : SyncPayload> readDue(
        person: String,
        domain: SyncDomain<T>,
        due: Set<Repair>,
    ): SyncResult<Unit> {
        val name = domain.key.name
        val passedOver = store.passedOver(person, name).filter { it.appVersion != appVersion }.map { it.itemId }
        if (null in passedOver) {
            val all = readAll(person, domain)
            if (all is SyncResult.Failure) return all
        }
        val ids = due.flatMap { domain.rowsOf(it.item) } + passedOver.filterNotNull()
        for (asked in ids.distinct().chunked(pageSize)) {
            val page =
                when (val answer = server.read(name, asked)) {
                    is SyncResult.Failure -> return answer
                    is SyncResult.Success -> answer.value
                }
            if (page.hasMore) return SyncResult.Failure(AnswerCutShort)
            store.inTransaction {
                val left = rowsToLeave(person, domain, answered = due)
                val arrived =
                    page.items.map { take(person = person, domain = domain, text = it, left = left) }.toSet()
                // A row without a readable id could be any of those that seem to be missing.
                if (null !in arrived) removeGone(person, domain, asked.filter { it !in arrived && it !in left })
            }
        }
        return SyncResult.Success(Unit)
    }

    /** Removes the rows called [ids], which the server doesn't have, except what the person made and it did not take. */
    private suspend fun removeGone(
        person: String,
        domain: SyncDomain<*>,
        ids: List<String>,
    ) {
        val givenUp = outbox.givenUpNewItems(person).flatMap(domain.rowsOf).toSet()
        for (id in ids) {
            val isOnlyHere = id in givenUp && domain.table.revisionOf(id) == 0L
            if (!isOnlyHere) write(person, domain, id) { domain.table.remove(id) }
        }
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

    /**
     * Brings one row to the device, unless it is among those [left] alone or older than what is there. Returns the row's
     * id, or null if it can't be read.
     */
    private suspend fun <T : SyncPayload> take(
        person: String,
        domain: SyncDomain<T>,
        text: String,
        left: Set<String>,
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
        if (!isOld && row.id !in left) {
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
        val left = rowsToLeave(person, domain)
        for ([id, revision] in missing) {
            val isConfirmed = revision > 0
            if (isConfirmed && domain.table.revisionOf(id) == revision && id !in left) {
                write(person, domain, id) { domain.table.remove(id) }
            }
        }
    }

    /**
     * The rows that have to stay as they are: those with an unsent edit, and those owed a new reading, unless it is one of
     * [answered] that is being dealt with. Ask in the transaction that writes, or an edit could come in between.
     */
    private suspend fun rowsToLeave(
        person: String,
        domain: SyncDomain<*>,
        answered: Set<Repair> = emptySet(),
    ): Set<String> {
        val owed = outbox.repairs(person).filter { it !in answered }.map { it.item }
        return (outbox.unsentItems(person) + owed).flatMap(domain.rowsOf).toSet()
    }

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
        if ("id" !in form.elementNames) return null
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

    /** The rows left out would read as rows that are gone. */
    private object AnswerCutShort : SyncFailure {
        override val code: String get() = "SYNC_ANSWER_CUT_SHORT"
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
