package com.calypsan.synckit.client

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DigestComputer
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncEvent
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.Repair
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.serialization.KSerializer
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.elementNames
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days

/**
 * Brings the server's changes to the device, without undoing what the person has not sent yet.
 *
 * - A page of rows and the cursor behind it are saved in one transaction. The cursor means that everything up to there was
 *   saved, left alone for a reason below, or noted as [PassedOver].
 * - A row this version of the app can't read or save is noted, and the rest goes on.
 * - An older revision never replaces a newer one. Only after the server was asked for a row, or for everything, does its
 *   answer replace what was here before: then a backup was restored, and its revisions are lower.
 * - A row with an unsent edit is left alone, deletes included. Once the edit is over, the row is left to [readAgain]: a
 *   page may have been on its way since before the server had the edit.
 * - A row is removed for being absent only if the server was asked for it, or for everything, and never together with
 *   others that belong to it.
 * - Something the person made and the server refused stays until the person lets it go.
 *
 * Bring one domain up to date at a time: nothing here waits for another call to finish. A [SyncLoop] sees to that, and
 * to when each of these is called.
 */
class SyncClient(
    private val server: SyncServer,
    private val store: ProgressStore,
    private val outbox: Outbox,
    private val json: Json,
    /** The version of the app, noted with each row it has to pass over. */
    private val appVersion: String,
    private val clock: Clock,
    /** How many rows to ask for at once. The server must be willing to give that many. */
    private val pageSize: Int = 100,
) {
    /** See [SyncServer.live]. */
    internal fun live(): Flow<SyncFrame>? = server.live()

    /** Whether a message on the live connection says that there is something to fetch. */
    internal fun isReasonToLook(message: SyncFrame): Boolean =
        when (readOrNull(SyncControl.serializer(), message.json)) {
            SyncControl.DataChanged, is SyncControl.CursorStale -> true

            // What a person may see can't be found by looking for what changed. The rest asks for nothing.
            is SyncControl.AccessChanged, is SyncControl.AppMessage, SyncControl.Heartbeat, null -> false
        }

    /**
     * Brings changes from the live connection to [person]'s copy of [domain], by the same rules as a page. The cursor stays:
     * only a page can say that there was nothing else.
     *
     * One that can't be read is skipped. The next page has it too, and notes it.
     */
    internal suspend fun <T : SyncPayload> receive(
        person: String,
        domain: SyncDomain<T>,
        changes: List<SyncFrame>,
    ) {
        val events = changes.mapNotNull { readOrNull(SyncEvent.serializer(domain.key.serializer), it.json) }
        store.inTransaction {
            val cursor = progress(person, domain).cursor
            val kept = keptRows(person, domain)
            // One from before the cursor is history: its row may have been deleted since, with nothing left here to tell.
            for (event in events.filter { it.revision > cursor }) {
                when (event) {
                    is SyncEvent.Created -> {
                        put(person = person, domain = domain, row = event.payload, kept = kept)
                    }

                    is SyncEvent.Updated -> {
                        put(person = person, domain = domain, row = event.payload, kept = kept)
                    }

                    is SyncEvent.Deleted -> {
                        if (!domain.hasNewer(event.id, event.revision)) {
                            removeGone(person = person, domain = domain, id = event.id, kept = kept)
                        }
                    }
                }
            }
        }
    }

    private fun <R> readOrNull(
        serializer: KSerializer<R>,
        text: String,
    ): R? =
        try {
            json.decodeFromString(serializer, text)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            null
        }

    /** What is new in [domains] for [person]. */
    internal suspend fun changes(
        person: String,
        domains: List<SyncDomain<*>>,
    ): SyncResult<Changes> = server.changes(domains.associate { it.key.name to progress(person, it).cursor })

    /**
     * Brings [person]'s copy of [domain] up to date, given the [changes] there are: with what is new, or from the
     * beginning if the server was restored, if it has forgotten deletes the device may have missed, or if the copy is in
     * doubt.
     */
    internal suspend fun <T : SyncPayload> follow(
        person: String,
        domain: SyncDomain<T>,
        changes: Changes,
    ): SyncResult<Unit> {
        val name = domain.key.name
        val forgottenUpTo = changes.forgottenUpTo[name] ?: 0
        val known = store.progress(person, name)
        if (known == null) {
            val start = Progress(history = changes.history, forgottenUpTo = forgottenUpTo, checkedAt = clock.now())
            store.saveProgress(person, name, start)
        } else {
            val history = changes.history ?: known.history
            val hasMissedDeletes = forgottenUpTo > maxOf(known.cursor, known.forgottenUpTo)
            if (history != known.history || hasMissedDeletes || known.isInDoubt) {
                // Saved only at the end, so that a reading that is cut short is begun again.
                val start = known.copy(history = history, forgottenUpTo = forgottenUpTo)
                return readAll(person, domain, start)
            }
        }
        return if (name in changes.domains) catchUp(person, domain) else SyncResult.Success(Unit)
    }

    /**
     * Compares those of [domains] that were not compared for a day, and returns the ones that are not as on the server.
     * Call it when they are up to date. If the server can't be asked, none are, and the next call tries again.
     */
    internal suspend fun differing(
        person: String,
        domains: List<SyncDomain<*>>,
    ): List<SyncDomain<*>> {
        val digests =
            domains.mapNotNull { domain -> digestIfDue(person, domain)?.let { domain to it } }
        if (digests.isEmpty()) return []
        val asked = digests.associate { [domain, digest] -> domain.key.name to digest.cursor }
        val answer = attempt { server.digests(asked) }
        if (answer !is SyncResult.Success) return []
        val [different, same] =
            digests.partition { [domain, digest] -> (answer.value[domain.key.name] ?: digest) != digest }
        for ([domain, _] in same) {
            store.inTransaction {
                store.saveProgress(person, domain.key.name, progress(person, domain).copy(checkedAt = clock.now()))
            }
        }
        return different.map { [domain, _] -> domain }
    }

    /** The fingerprint of [person]'s copy of [domain], unless it was compared lately or is known not to be the same. */
    private suspend fun digestIfDue(
        person: String,
        domain: SyncDomain<*>,
    ): DomainDigest? =
        store.inTransaction {
            val name = domain.key.name
            val progress = progress(person, domain)
            // Either way: the clock may have been wrong when it was last compared.
            val isDue = progress.checkedAt?.let { (clock.now() - it).absoluteValue >= CHECKED_EVERY } ?: true
            val isComparable =
                isDue && keptRows(person, domain).always.isEmpty() && store.passedOver(person, name).isEmpty()
            ifOrNull(isComparable) {
                // One above the cursor counts: now that everything is here, it isn't on the server.
                val confirmed = domain.table.revisions().filterValues { it > 0 }
                DigestComputer.compute(progress.cursor, confirmed.toList())
            }
        }

    /** Makes [person]'s copy of [domain], which is among the [differing], like the server's. */
    internal suspend fun putRight(
        person: String,
        domain: SyncDomain<*>,
    ): SyncResult<Unit> {
        val cursor = progress(person, domain).cursor
        val caughtUp = catchUp(person, domain)
        // If there was something new, that may have been the difference. The next comparison tells.
        val isExplained = caughtUp is SyncResult.Failure || progress(person, domain).cursor != cursor
        if (isExplained) return caughtUp
        // If the reading is cut short, a row it couldn't save may keep the next comparison from being made.
        store.inTransaction {
            store.saveProgress(person, domain.key.name, progress(person, domain).copy(isInDoubt = true))
        }
        return readAll(person, domain)
    }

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
            forEachPage(name, since = progress(person, domain).cursor) { rows, cursor ->
                store.inTransaction {
                    val kept = keptRows(person, domain)
                    for (row in rows) {
                        val _ = take(person = person, domain = domain, text = row, kept = kept)
                    }
                    store.saveProgress(person, name, progress(person, domain).copy(cursor = cursor))
                }
            }
        return result.withoutValue()
    }

    /**
     * Reads all of [domain] again from the beginning, and then removes the rows the server no longer has. Those it never
     * confirmed stay, and so do those with an unsent edit. What the server has replaces what was here before, even if that
     * had a higher revision.
     *
     * If it fails halfway, nothing is removed and the cursor stays where it was. The next call starts over.
     */
    suspend fun <T : SyncPayload> readAll(
        person: String,
        domain: SyncDomain<T>,
    ): SyncResult<Unit> = readAll(person, domain, start = progress(person, domain))

    /** Saves [start] with the new cursor once everything is read. */
    private suspend fun <T : SyncPayload> readAll(
        person: String,
        domain: SyncDomain<T>,
        start: Progress,
    ): SyncResult<Unit> {
        val name = domain.key.name
        // Only what was here before the first question can be missing from the answers.
        val before = store.inTransaction { domain.table.revisions() }
        val arrived = mutableSetOf<String?>()
        val result =
            forEachPage(name, since = 0) { rows, _ ->
                store.inTransaction {
                    val kept = keptRows(person, domain)
                    rows.mapTo(arrived) {
                        take(person = person, domain = domain, text = it, kept = kept, before = before)
                    }
                }
            }
        if (result is SyncResult.Success) {
            store.inTransaction {
                // A row without a readable id could be any of those that seem to be missing.
                if (null !in arrived) {
                    // Notes on rows that are neither there nor here. One on a row that is here is for whoever reads that again.
                    val absent = store.passedOver(person, name).map { it.itemId }.filter { it !in arrived }
                    for (id in absent) {
                        if (id == null || domain.table.revisionOf(id) == null) store.deletePassedOver(person, name, id)
                    }
                    removeMissing(person, domain, before.filterKeys { it !in arrived })
                }
                val end = start.copy(cursor = result.value, checkedAt = clock.now(), isInDoubt = false)
                store.saveProgress(person, name, end)
            }
        }
        return result.withoutValue()
    }

    /**
     * Reads single items again: those whose edit is over, and those an earlier version of the app had to pass over.
     * [domains] are all the app has, because a repair that concerns none of them is taken to be done.
     *
     * Trouble with one domain doesn't keep the others from being read. Returns the first failure; what it concerned is
     * read the next time. That a server doesn't have a domain is not one. Without a connection, the others are not tried.
     */
    suspend fun readAgain(
        person: String,
        domains: List<SyncDomain<*>>,
    ): SyncResult<Unit> {
        val unsent = outbox.unsentItems(person)
        val due = outbox.repairs(person).filter { it.item !in unsent }.toSet()
        val unread = domains.toMutableSet()
        var trouble: SyncResult.Failure? = null
        for (domain in domains) {
            val outcome = attempt { readDue(person, domain, due) }
            if (outcome !is SyncResult.Failure) {
                unread -= domain
                continue
            }
            // A server that doesn't have the domain is no trouble. It may have it one day, so the repair stays.
            if (outcome.failure !is SyncError.UnknownDomain) trouble = trouble ?: outcome
            if (outcome.failure.meaning.isUnreached()) break
        }
        val isDone = { repair: Repair -> unread.all { domain -> domain.rowsOf(repair.item).isEmpty() } }
        for (repair in due.filter(isDone)) outbox.settle(repair)
        return trouble ?: SyncResult.Success(Unit)
    }

    /** Reads the rows of [domain] that the repairs in [due] are about, and those an earlier version passed over. */
    private suspend fun <T : SyncPayload> readDue(
        person: String,
        domain: SyncDomain<T>,
        due: Set<Repair>,
    ): SyncResult<Unit> {
        val name = domain.key.name
        if (null in passedOverEarlier(person, name)) {
            val all = readAll(person, domain)
            if (all is SyncResult.Failure) return all
        }
        val waiting = keptRows(person, domain, answered = due).always
        val retried = passedOverEarlier(person, name).filterNotNull().filter { it !in waiting }
        val ids = due.flatMap { domain.rowsOf(it.item) } + retried
        for (asked in ids.distinct().chunked(pageSize)) {
            val before = store.inTransaction { domain.revisionsOf(asked) }
            val page =
                when (val answer = server.read(name, asked)) {
                    is SyncResult.Failure -> return answer
                    is SyncResult.Success -> answer.value
                }
            if (page.hasMore) return SyncResult.Failure(AnswerCutShort)
            store.inTransaction {
                val kept = keptRows(person, domain, answered = due)
                val arrived =
                    page.items
                        .map { take(person = person, domain = domain, text = it, kept = kept, before = before) }
                        .toSet()
                for (id in asked.filter { it !in arrived }) {
                    if (null in arrived) {
                        // It may be the row without a readable id.
                        passOver(person = person, domain = domain, id = id, error = NOT_IDENTIFIED)
                    } else {
                        removeGone(person = person, domain = domain, id = id, kept = kept)
                    }
                }
            }
        }
        return SyncResult.Success(Unit)
    }

    private suspend fun progress(
        person: String,
        domain: SyncDomain<*>,
    ): Progress = store.progress(person, domain.key.name) ?: Progress()

    /** The ids of the rows another version of the app could not use; null for one without a readable id. */
    private suspend fun passedOverEarlier(
        person: String,
        domain: String,
    ): List<String?> = store.passedOver(person, domain).filter { it.appVersion != appVersion }.map { it.itemId }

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
     * Brings one row to the device, unless what is there is newer or among the [kept]. Returns the row's id, or null if it
     * can't be read. See [put] for [before].
     */
    private suspend fun <T : SyncPayload> take(
        person: String,
        domain: SyncDomain<T>,
        text: String,
        kept: KeptRows,
        before: Map<String, Long> = emptyMap(),
    ): String? {
        val row =
            try {
                json.decodeFromString(domain.key.serializer, text)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                val id = idIn(text, domain.key.serializer.descriptor)
                passOver(person = person, domain = domain, id = id, error = e.name())
                return id
            }
        put(person = person, domain = domain, row = row, kept = kept, before = before)
        return row.id
    }

    /**
     * Brings [row] to the device, unless what is there is newer or among the [kept]. A row that is still as it was [before]
     * the server was asked is never newer than the answer, whatever its revision.
     */
    private suspend fun <T : SyncPayload> put(
        person: String,
        domain: SyncDomain<T>,
        row: T,
        kept: KeptRows,
        before: Map<String, Long> = emptyMap(),
    ) {
        val isNewerHere =
            domain.hasNewer(row.id, row.revision) && domain.table.revisionOf(row.id) != before[row.id]
        when {
            isNewerHere || row.id in kept.always -> Unit
            row.deletedAt == null -> write(person, domain, row.id) { domain.table.save(row) }
            else -> removeGone(person = person, domain = domain, id = row.id, kept = kept)
        }
    }

    /** Removes the row called [id], which the server doesn't have, unless it is among the [kept]. */
    private suspend fun removeGone(
        person: String,
        domain: SyncDomain<*>,
        id: String,
        kept: KeptRows,
    ) {
        when {
            id in kept.always -> Unit

            // The server's answer has been dealt with: the row may be nowhere but here.
            id in kept.ifUnconfirmed && domain.table.revisionOf(id) == 0L -> forget(person, domain, id)

            else -> write(person, domain, id) { domain.table.remove(id) }
        }
    }

    /** Removes those of [missing], ids with the revision they had, that are still as they were. */
    private suspend fun removeMissing(
        person: String,
        domain: SyncDomain<*>,
        missing: Map<String, Long>,
    ) {
        val kept = keptRows(person, domain)
        for ([id, revision] in missing) {
            val isConfirmed = revision > 0
            if (isConfirmed && domain.table.revisionOf(id) == revision && id !in kept.always) {
                write(person, domain, id) { domain.table.remove(id) }
            }
        }
    }

    /** The rows of one domain that have to stay as they are. */
    private data class KeptRows(
        /** Those with an unsent edit, and those owed a new reading. */
        val always: Set<String>,
        /** Those the person may have made and the server did not take. They stay if it has never confirmed them. */
        val ifUnconfirmed: Set<String>,
    )

    /**
     * Which rows of [domain] have to stay. The repairs in [answered] don't count, because they are being dealt with. Ask in
     * the transaction that writes, or an edit could come in between.
     */
    private suspend fun keptRows(
        person: String,
        domain: SyncDomain<*>,
        answered: Set<Repair> = emptySet(),
    ): KeptRows {
        val owed = outbox.repairs(person).filter { it !in answered }.map { it.item }
        return KeptRows(
            always = (outbox.unsentItems(person) + owed).flatMap(domain.rowsOf).toSet(),
            ifUnconfirmed = outbox.givenUpNewItems(person).flatMap(domain.rowsOf).toSet(),
        )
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
            passOver(person = person, domain = domain, id = id, error = e.name())
            return
        }
        forget(person, domain, id)
    }

    /** Drops the note about the row called [id], if there is one. */
    private suspend fun forget(
        person: String,
        domain: SyncDomain<*>,
        id: String,
    ) = store.deletePassedOver(person, domain.key.name, id)

    private suspend fun passOver(
        person: String,
        domain: SyncDomain<*>,
        id: String?,
        error: String,
    ) = store.savePassedOver(
        PassedOver(
            owner = person,
            domain = domain.key.name,
            itemId = id,
            appVersion = appVersion,
            error = error,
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

    private companion object {
        /** Noted for a row that was asked for and may be the one that came without a readable id. */
        const val NOT_IDENTIFIED = "NotIdentified"

        val CHECKED_EVERY = 1.days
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

/** Whether the device has the row called [id] in a newer form than [revision]. */
private suspend fun SyncDomain<*>.hasNewer(
    id: String,
    revision: Long,
): Boolean = (table.revisionOf(id) ?: 0) > revision

/** The revisions of those of [ids] that are here. */
private suspend fun SyncDomain<*>.revisionsOf(ids: List<String>): Map<String, Long> =
    buildMap {
        for (id in ids) table.revisionOf(id)?.let { put(id, it) }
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
