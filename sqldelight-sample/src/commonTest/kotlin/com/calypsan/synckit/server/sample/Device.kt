package com.calypsan.synckit.server.sample

import com.calypsan.synckit.client.MirrorTable
import com.calypsan.synckit.client.SyncClient
import com.calypsan.synckit.client.SyncDomain
import com.calypsan.synckit.client.SyncLoop
import com.calypsan.synckit.client.SyncServer
import com.calypsan.synckit.client.testing.InMemoryProgressStore
import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditSender
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.OutboxChannel
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.testing.InMemoryOutboxStore
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.KSerializer
import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.random.Random
import kotlin.time.Clock
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

private object Offline : SyncFailure {
    override val code: String get() = "OFFLINE"
    override val meaning: FailureMeaning get() = FailureMeaning.NOT_DELIVERED
}

private object NoAnswer : SyncFailure {
    override val code: String get() = "NO_ANSWER"
    override val meaning: FailureMeaning get() = FailureMeaning.NO_ANSWER
}

/**
 * [person]'s connection to [server], as an app would write one: everything travels as JSON, and the person is the one who
 * is signed in. It can be cut, and it can lose answers.
 */
internal class Connection(
    var server: SampleServer,
    private val person: String,
) : SyncServer,
    EditSender {
    private val online = MutableStateFlow(true)

    /** How often it was cut. Counted, so that nobody can miss a cut that is over at once. */
    private val cuts = MutableStateFlow(0)

    fun cut() {
        online.value = false
        cuts.update { it + 1 }
    }

    fun mend() {
        online.value = true
    }

    /** Whether what is sent arrives but the answer doesn't. */
    var losesAnswers = false

    override suspend fun changes(cursors: Map<String, Long>): SyncResult<Changes> =
        call(Changes.serializer()) { SyncResult.Success(server.answers.changes(person, cursors)) }

    override suspend fun digests(cursors: Map<String, Long>): SyncResult<Map<String, DomainDigest>> =
        call(MapSerializer(String.serializer(), DomainDigest.serializer())) {
            SyncResult.Success(server.answers.digests(person, cursors))
        }

    override suspend fun pull(
        domain: String,
        since: Long,
        limit: Int,
    ): SyncResult<SyncPage> = call(SyncPage.serializer()) { server.answers.pull(person, domain, since, limit) }

    override suspend fun read(
        domain: String,
        ids: List<String>,
    ): SyncResult<SyncPage> = call(SyncPage.serializer()) { server.answers.read(person, domain, ids) }

    override fun live(): Flow<SyncFrame> =
        channelFlow {
            val before = cuts.value
            check(online.value) { "offline" }
            launch {
                val _ = cuts.first { it != before }
                error("the connection is gone")
            }
            server.live.listen(person).collect { send(passOn(SyncFrame.serializer(), it)) }
        }

    override suspend fun send(edit: QueuedEdit): SyncResult<Unit> =
        call(Unit.serializer()) {
            val id = edit.item.id
            when (edit.kind) {
                EditKind.DELETE -> {
                    server.edits.delete(person, edit.id, server.notes, id)
                }

                EditKind.CREATE -> {
                    server.edits.change(person, edit.id, server.notes, id) { current ->
                        SyncResult.Success(current ?: NoteRow(id, textOf(edit)))
                    }
                }

                EditKind.UPDATE, EditKind.UPSERT -> {
                    server.edits.change(person, edit.id, server.notes, id) { current ->
                        if (current == null) {
                            SyncResult.Failure(SyncError.NotFound("notes", id))
                        } else {
                            SyncResult.Success(current.copy(text = textOf(edit)))
                        }
                    }
                }
            }
        }

    private fun textOf(edit: QueuedEdit): String = Json.decodeFromString(edit.payload)

    private suspend fun <T> call(
        serializer: KSerializer<T>,
        ask: suspend () -> SyncResult<T>,
    ): SyncResult<T> {
        if (!online.value) return SyncResult.Failure(Offline)
        val answer = ask()
        if (losesAnswers || !online.value) return SyncResult.Failure(NoAnswer)
        return when (answer) {
            is SyncResult.Success -> SyncResult.Success(passOn(serializer, answer.value))
            is SyncResult.Failure -> SyncResult.Failure(passOnFailure(answer.failure))
        }
    }

    private fun passOnFailure(failure: SyncFailure): SyncFailure =
        if (failure is SyncError) passOn(SyncError.serializer(), failure) else failure

    private fun <T> passOn(
        serializer: KSerializer<T>,
        value: T,
    ): T = Json.decodeFromString(serializer, Json.encodeToString(serializer, value))
}

private class NoteMirror : MirrorTable<NoteRow> {
    val rows = MutableStateFlow(emptyMap<String, NoteRow>())

    override suspend fun save(row: NoteRow) {
        rows.value += row.id to row
    }

    override suspend fun remove(id: String) {
        rows.value -= id
    }

    override suspend fun revisionOf(id: String): Long? = rows.value[id]?.revision

    override suspend fun revisions(): Map<String, Long> = rows.value.mapValues { it.value.revision }
}

/** One of [person]'s devices: the whole client side of the kit, as an app puts it together. */
internal class Device private constructor(
    server: SampleServer,
    private val person: String,
) {
    val connection = Connection(server, person)
    private val table = NoteMirror()
    private val channel = OutboxChannel("notes", String.serializer(), EditKind.entries.toSet(), isSafeToRepeat = true)
    val outbox =
        Outbox(
            store = InMemoryOutboxStore(),
            channels = [channel],
            sender = connection,
            json = Json,
            clock = Clock.System,
            newId = { "${Random.nextLong().toULong()}" },
        )
    private val loop =
        SyncLoop(
            client =
                SyncClient(
                    connection,
                    InMemoryProgressStore(),
                    outbox,
                    Json,
                    appVersion = "1.0",
                    clock = Clock.System,
                ),
            outbox = outbox,
            domains = [SyncDomain(SyncDomainKey("notes", NoteRow.serializer()), table)],
        )

    /** Syncs until it is cancelled. */
    suspend fun run(): Nothing = loop.run(person)

    /** What the person sees: each note's text by id. */
    fun shown(): Map<String, String> = table.rows.value.mapValues { it.value.text }

    suspend fun add(
        id: String,
        text: String,
    ) = edit(id, text, EditKind.CREATE)

    suspend fun rewrite(
        id: String,
        text: String,
    ) = edit(id, text, EditKind.UPDATE)

    private suspend fun edit(
        id: String,
        text: String,
        kind: EditKind,
    ) {
        val _ =
            outbox.edit(person = person, channel = channel, itemId = id, edit = text, kind = kind) {
                table.save(NoteRow(id, text, revision = table.revisionOf(id) ?: 0))
            }
    }

    suspend fun delete(id: String) {
        val _ = outbox.delete(person = person, channel = channel, itemId = id, edit = "") { table.remove(id) }
    }

    fun goOffline() {
        connection.cut()
    }

    suspend fun comeBack() {
        connection.losesAnswers = false
        connection.mend()
        val _ = loop.syncNow()
    }

    /** Looks at the server now. */
    suspend fun syncNow() = loop.syncNow()

    suspend fun hasUnsent(): Boolean = outbox.unsentItems(person).isNotEmpty()

    companion object {
        suspend fun signedIn(
            server: SampleServer,
            person: String = "ann",
        ) = Device(server, person).apply { outbox.signedInAs(person) }
    }
}

/** What the server has for [person]: each note's text by id. */
internal suspend fun SampleServer.shown(person: String = "ann"): Map<String, String> =
    store
        .read { notes.table.above(person, since = 0, limit = Int.MAX_VALUE) }
        .filter { it.deletedAt == null }
        .associate { it.id to it.text }

/** Waits until [what] is so, and says how things are if that takes too long. */
internal suspend fun eventually(
    state: suspend () -> Any,
    what: suspend () -> Boolean,
) {
    val done = withTimeoutOrNull(20.seconds) { while (!what()) delay(5.milliseconds) }
    checkNotNull(done) { "It never came to that. Now: ${state()}" }
}
