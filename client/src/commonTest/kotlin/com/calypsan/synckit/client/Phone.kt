package com.calypsan.synckit.client

import com.calypsan.synckit.client.testing.InMemoryProgressStore
import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DigestComputer
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncEvent
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.OutboxChannel
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.testing.InMemoryOutboxStore
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration.Companion.milliseconds

@Serializable
internal data class Note(
    override val id: String,
    override val revision: Long,
    val text: String = "",
    override val deletedAt: Long? = null,
) : SyncPayload

/** A tag on a note. Its id is made of two others and is not sent. */
@Serializable
internal data class Tagging(
    val note: String,
    val tag: String,
    override val revision: Long,
    override val deletedAt: Long? = null,
) : SyncPayload {
    override val id: String get() = "$note:$tag"
}

internal object Offline : SyncFailure {
    override val code: String get() = "OFFLINE"
    override val meaning: FailureMeaning get() = FailureMeaning.NOT_DELIVERED
}

internal object NoAnswer : SyncFailure {
    override val code: String get() = "NO_ANSWER"
    override val meaning: FailureMeaning get() = FailureMeaning.NO_ANSWER
}

internal fun control(message: SyncControl) =
    SyncFrame(SyncFrame.CONTROL, json = Json.encodeToString(SyncControl.serializer(), message))

/** One of the app's tables. [refuses] names the ids it can't write. */
internal class MemoryTable<T : SyncPayload> : MirrorTable<T> {
    val rows = mutableMapOf<String, T>()
    var refuses = emptySet<String>()

    /** Whether it can't even be read. */
    var isBroken = false

    override suspend fun save(row: T) {
        check(row.id !in refuses) { "can't write ${row.id}" }
        rows[row.id] = row
    }

    override suspend fun remove(id: String) {
        check(id !in refuses) { "can't remove $id" }
        val _ = rows.remove(id)
    }

    override suspend fun revisionOf(id: String): Long? {
        check(!isBroken) { "the disk is broken" }
        return rows[id]?.revision
    }

    override suspend fun revisions(): Map<String, Long> = rows.mapValues { it.value.revision }
}

/** The app's one database: what a failed transaction wrote is undone in [table] too. */
internal class AppDatabase(
    private val table: MemoryTable<Note>,
    private val progress: InMemoryProgressStore = InMemoryProgressStore(),
) : ProgressStore by progress {
    override suspend fun <R> inTransaction(block: suspend () -> R): R =
        progress.inTransaction {
            val before = table.rows.toMap()
            var isDone = false
            try {
                block().also { isDone = true }
            } finally {
                if (!isDone) {
                    table.rows.clear()
                    table.rows.putAll(before)
                }
            }
        }
}

/** A server whose rows are kept as the text it sends, so a test can make one that can't be read. */
internal class FakeServer : SyncServer {
    private val rows = mutableMapOf<String, Pair<Long, String>>()

    /** What was asked for: the revision each request started from. */
    val asked = mutableListOf<Long>()

    /** Runs before each answer, with the number of the request. */
    var beforeAnswer: suspend (Int) -> Unit = {}

    /** Runs before each page arrives, but after the server has looked, with the number of the request. */
    var beforePageArrives: suspend (Int) -> Unit = {}

    /** Answers in place of the server when it gives something. */
    var answer: (since: Long) -> SyncResult<SyncPage>? = { null }

    fun has(vararg notes: Note) {
        for (note in notes) hasText(note.id, note.revision, Json.encodeToString(note))
    }

    fun hasText(
        key: String,
        revision: Long,
        text: String,
    ) {
        rows[key] = revision to text
    }

    fun forgets(key: String) {
        val _ = rows.remove(key)
    }

    /** The ids each reading asked for. */
    val read = mutableListOf<List<String>>()

    /** Runs before a reading is answered, but after the server has looked. */
    var beforeReadArrives: suspend () -> Unit = {}

    /** A domain whose readings all fail. */
    var failsReading: String? = null

    /** Why they fail. May throw, as an app's own code can. */
    var readFailure: () -> SyncFailure = { Offline }

    /** Answers a reading in place of the server when it gives something. */
    var readAnswer: (ids: List<String>) -> SyncResult<SyncPage>? = { null }

    /** The cursors each question about what changed came with. */
    val askedWhatChanged = mutableListOf<Map<String, Long>>()

    /** Answers the question about what changed in place of the server when it gives something. */
    var changesAnswer: () -> SyncResult<Changes>? = { null }

    /** The name of its history, if it has one. */
    var history: String? = null

    /** The highest revision of a deleted row that it forgot. */
    var forgottenUpTo = 0L

    /** Whether it can be compared with. */
    var isComparable = false

    /** The cursors each comparison came with. */
    val compared = mutableListOf<Map<String, Long>>()

    /** Runs before the fingerprints are made. May throw. */
    var beforeComparing: suspend () -> Unit = {}

    /** The domains that give no pages, and why. */
    val pullFailures = mutableMapOf<String, SyncFailure>()

    /** The domains pages were asked of, in order. */
    val pulled = mutableListOf<String>()

    /** Whether it has a live connection to offer. */
    var isLive = false

    /** How often one was asked for. */
    var connections = 0

    /** Runs before the server says that it is listening. May throw. */
    var beforeListening: suspend () -> Unit = {}

    private var wire = Channel<SyncFrame>()

    override fun live(): Flow<SyncFrame>? =
        flow {
            connections++
            beforeListening()
            wire = Channel(Channel.UNLIMITED)
            emit(control(SyncControl.Heartbeat))
            emitAll(wire.receiveAsFlow())
        }.takeIf { isLive }

    /** Sends a change to [note], and only that: [has] is what makes it one of the server's rows. */
    fun tells(note: Note) = tells(frameOf(note))

    /** A change to [note], as it travels. */
    fun frameOf(note: Note): SyncFrame {
        val event =
            if (note.deletedAt == null) {
                SyncEvent.Updated(note.id, note.revision, occurredAt = 0, payload = note)
            } else {
                SyncEvent.Deleted(note.id, note.revision, occurredAt = 0)
            }
        return SyncFrame("notes", note.revision, Json.encodeToString(SyncEvent.serializer(Note.serializer()), event))
    }

    fun tells(frame: SyncFrame) {
        val _ = wire.trySend(frame)
    }

    /** The live connection goes, because of [reason] if there is one. */
    fun hangsUp(reason: Exception? = null) {
        val _ = wire.close(reason)
    }

    override suspend fun changes(cursors: Map<String, Long>): SyncResult<Changes> {
        askedWhatChanged += cursors
        val newest = rows.values.maxOfOrNull { [revision, _] -> revision } ?: 0
        val changed = cursors.filterValues { it < newest }.keys
        val forgotten = if (forgottenUpTo > 0) cursors.mapValues { forgottenUpTo } else emptyMap()
        return changesAnswer() ?: SyncResult.Success(Changes(changed, history, forgotten))
    }

    override suspend fun digests(cursors: Map<String, Long>): SyncResult<Map<String, DomainDigest>> {
        if (!isComparable) return SyncResult.Success(emptyMap())
        compared += cursors
        beforeComparing()
        val live = rows.filterValues { [_, text] -> "deletedAt" !in text }.mapValues { [_, row] -> row.first }
        return SyncResult.Success(
            cursors.mapValues { [_, cursor] ->
                DigestComputer.compute(cursor, live.filterValues { it <= cursor }.toList())
            },
        )
    }

    /** Somebody restores a backup, in which there were only these [notes]. */
    fun isRestoredTo(
        vararg notes: Note,
        history: String? = "second",
    ) {
        rows.clear()
        has(*notes)
        this.history = history
    }

    override suspend fun read(
        domain: String,
        ids: List<String>,
    ): SyncResult<SyncPage> {
        if (domain == failsReading) return SyncResult.Failure(readFailure())
        read += ids
        val items = ids.mapNotNull { rows[it] }.map { [_, text] -> text }
        beforeReadArrives()
        return readAnswer(ids) ?: SyncResult.Success(SyncPage(domain, items, nextCursor = null, hasMore = false))
    }

    override suspend fun pull(
        domain: String,
        since: Long,
        limit: Int,
    ): SyncResult<SyncPage> {
        asked += since
        pulled += domain
        pullFailures[domain]?.let { return SyncResult.Failure(it) }
        beforeAnswer(asked.size)
        answer(since)?.let { return it }
        val newer = rows.values.filter { [revision, _] -> revision > since }.sortedBy { [revision, _] -> revision }
        val page = newer.take(limit)
        beforePageArrives(asked.size)
        return SyncResult.Success(
            SyncPage(
                domain = domain,
                items = page.map { [_, text] -> text },
                nextCursor = page.lastOrNull()?.first,
                hasMore = newer.size > limit,
            ),
        )
    }
}

/** Ann's phone, which gets two rows at a time. */
internal class Phone(
    appVersion: String = "1.0",
    private val clock: Clock = Clock.System,
    edits: OutboxStore = InMemoryOutboxStore(),
) {
    val server = FakeServer()
    val table = MemoryTable<Note>()
    val store = AppDatabase(table)
    val notes = SyncDomain(SyncDomainKey("notes", Note.serializer()), table)
    private val channel = OutboxChannel("notes", String.serializer(), EditKind.entries.toSet(), isSafeToRepeat = true)
    private var ids = 0

    /** What the server says to an edit. */
    var verdict: SyncResult<Unit> = SyncResult.Success(Unit)

    /** What reached the sender, in order. */
    val sent = mutableListOf<String>()

    /** The ids Ann saw as each of them was sent. */
    val shownWhenSent = mutableListOf<Set<String>>()

    /** Runs as an edit is sent. */
    var onSend: suspend () -> Unit = {}

    val outbox =
        Outbox(
            store = edits,
            channels = [channel],
            sender = { edit ->
                sent += edit.item.id
                shownWhenSent += shown().keys.toSet()
                onSend()
                verdict
            },
            json = Json,
            clock = clock,
            newId = { "id${++ids}" },
        )

    val client = SyncClient(server, store, outbox, Json, appVersion, clock, pageSize = 2)

    suspend fun catchUp(domain: SyncDomain<Note> = notes) = client.catchUp("ann", domain)

    suspend fun readAll() = client.readAll("ann", notes)

    suspend fun readAgain(domain: SyncDomain<Note> = notes) = client.readAgain("ann", [domain])

    /** Another version of the app on the same phone. */
    fun updated(appVersion: String) = SyncClient(server, store, outbox, Json, appVersion, clock, pageSize = 2)

    suspend fun owed() = outbox.repairs("ann").map { it.item.id }

    /** Sends what is waiting, and the server says [verdict]. */
    suspend fun send(verdict: SyncResult<Unit> = SyncResult.Success(Unit)) {
        this.verdict = verdict
        val _ = outbox.sendWave()
    }

    /** Ann changes a note, or makes one, without the server knowing yet. */
    suspend fun edit(
        id: String,
        text: String,
        kind: EditKind = EditKind.UPDATE,
    ): String =
        outbox.edit("ann", channel, id, text, kind) {
            table.rows[id] = Note(id, table.rows[id]?.revision ?: 0, text)
        }

    /** What Ann sees: each note's text by id. */
    fun shown(): Map<String, String> = table.rows.mapValues { it.value.text }

    suspend fun cursor() = store.progress("ann", "notes")?.cursor ?: 0L

    suspend fun passedOver() = store.passedOver("ann", "notes")
}

internal suspend fun phone(
    appVersion: String = "1.0",
    clock: Clock = Clock.System,
    edits: OutboxStore = InMemoryOutboxStore(),
) = Phone(appVersion, clock, edits).apply { outbox.signedInAs("ann") }

/** Long enough for everything that is due now, and for nothing that waits. */
internal val aMoment = 1.milliseconds

internal fun Phone.loop(domains: List<SyncDomain<*>> = [notes]) = SyncLoop(client, outbox, domains)

/** Runs [block] while the phone syncs, and stops it afterwards. */
internal suspend fun Phone.syncing(
    loop: SyncLoop = loop(),
    block: suspend (SyncLoop) -> Unit,
) = coroutineScope {
    val running = launch { loop.run("ann") }
    delay(aMoment)
    block(loop)
    running.cancelAndJoin()
}

internal fun Phone.goOffline() {
    server.changesAnswer = { SyncResult.Failure(Offline) }
    verdict = SyncResult.Failure(Offline)
}

internal fun Phone.comeBack() {
    server.changesAnswer = { null }
    verdict = SyncResult.Success(Unit)
}
