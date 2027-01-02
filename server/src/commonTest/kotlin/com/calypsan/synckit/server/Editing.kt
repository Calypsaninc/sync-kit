package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Instant

internal val NOT_THERE = SyncResult.Failure(SyncError.NotFound("notes", "n"))

/** When everything happens, unless a test lets time pass. */
internal const val NOW = 1_000L

/** A server that starts with nothing. */
internal class Editing(
    mostWaiting: Int = 500,
) {
    val noteRows = MemoryTable()
    private val tagRows = MemoryTable()
    val notes = ServedDomain(SyncDomainKey("notes", Note.serializer()), noteRows)
    val tags = ServedDomain(SyncDomainKey("tags", Note.serializer()), tagRows)
    val store = MemoryStore([noteRows, tagRows])
    var time = Instant.fromEpochMilliseconds(NOW)
    val live = LiveUpdates(Json, mostWaiting)
    val edits =
        SyncEdits(
            store,
            object : Clock {
                override fun now() = time
            },
            live,
        )

    val answers = SyncAnswers([notes, tags], store, Json)

    /** Gives note "n" this [text], whether it is there or not. */
    suspend fun write(
        editId: String,
        text: String,
        owner: String = "ann",
    ) = edits.change(owner, editId, notes, "n") { SyncResult.Success(Note("n", text = text)) }

    /** Gives note "n" this [text] if it is there. */
    suspend fun rewrite(
        editId: String,
        text: String,
        owner: String = "ann",
    ) = edits.change(owner, editId, notes, "n") { current ->
        if (current == null) NOT_THERE else SyncResult.Success(current.copy(text = text))
    }

    suspend fun delete(
        editId: String,
        owner: String = "ann",
    ) = edits.delete(owner, editId, notes, "n")

    fun note(owner: String = "ann"): Note? = noteRows.rows[owner to "n"]
}
