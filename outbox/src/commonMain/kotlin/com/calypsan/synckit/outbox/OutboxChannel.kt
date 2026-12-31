package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.SyncResult
import kotlinx.serialization.KSerializer

/**
 * One kind of thing an app lets people edit offline, such as its notes.
 *
 * Not a data class: a channel is declared once, and `copy()` would pair a name with the wrong serializer.
 */
@Suppress("UseDataClass")
class OutboxChannel<T : Any>(
    /** The name its edits are stored under. */
    val name: String,
    /** The form of its edits. */
    val serializer: KSerializer<T>,
    /** The kinds of edit it takes. */
    val kinds: Set<EditKind>,
    /**
     * Whether the server can be sent the same edit twice without harm. If not, one that may have reached it is given up
     * instead of tried again, and only the person can send it once more.
     */
    val isSafeToRepeat: Boolean,
)

/** Sends one edit to the server, as [QueuedEdit.owner] and nobody else. */
fun interface EditSender {
    /**
     * Fails with what the server said, or with why it could not be asked. Something thrown counts as server trouble,
     * and a timeout of the sender's own as no answer.
     */
    suspend fun send(edit: QueuedEdit): SyncResult<Unit>
}
