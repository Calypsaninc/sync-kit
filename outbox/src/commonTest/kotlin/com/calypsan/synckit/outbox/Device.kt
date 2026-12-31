package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.testing.InMemoryOutboxStore
import io.kotest.matchers.nulls.shouldNotBeNull
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Instant

internal data class Failed(
    override val meaning: FailureMeaning,
) : SyncFailure {
    override val code: String get() = meaning.name
}

internal fun failing(meaning: FailureMeaning) = SyncResult.Failure(Failed(meaning))

internal val accepted = SyncResult.Success(Unit)

internal val notes = OutboxChannel("notes", String.serializer(), EditKind.entries.toSet(), isSafeToRepeat = true)
internal val payments =
    OutboxChannel("payments", String.serializer(), setOf(EditKind.CREATE), isSafeToRepeat = false)

/** An outbox with Ann signed in, a clock that only moves when told, and a server that says what [answer] says. */
internal class Device(
    val store: OutboxStore = InMemoryOutboxStore(),
) {
    var now = Instant.fromEpochMilliseconds(1_000_000)
    var answer: suspend (QueuedEdit) -> SyncResult<Unit> = { accepted }
    val sent = mutableListOf<String>()
    private var ids = 0

    private val clock =
        object : Clock {
            override fun now(): Instant = this@Device.now
        }

    val outbox =
        Outbox(
            store = store,
            channels = [notes, payments],
            sender = { edit ->
                sent += edit.payload
                answer(edit)
            },
            json = Json,
            clock = clock,
            newId = { "id${++ids}" },
        )

    suspend fun signIn() = apply { outbox.signedInAs("ann") }

    suspend fun edit(
        text: String,
        item: String = "n1",
        person: String = "ann",
        kind: EditKind = EditKind.UPDATE,
        channel: OutboxChannel<String> = notes,
        replacesQueued: Boolean = false,
        needs: List<ItemRef> = [],
        onDevice: suspend () -> Unit = {},
    ): String = outbox.edit(person, channel, item, text, kind, replacesQueued, needs, onDevice)

    suspend fun delete(
        item: String,
        onDevice: suspend () -> Unit = {},
    ): String? = outbox.delete("ann", notes, item, "delete $item", onDevice)

    /** Fails [times] waves in a row with server trouble, each one when it is due. */
    suspend fun haveTrouble(times: Int) {
        answer = { failing(FailureMeaning.SERVER_TROUBLE) }
        repeat(times) {
            now += outbox.sendWave().retryIn ?: Duration.ZERO
        }
    }

    suspend fun stored(id: String): QueuedEdit = store.find(id).shouldNotBeNull()
}

internal suspend fun device() = Device().signIn()
