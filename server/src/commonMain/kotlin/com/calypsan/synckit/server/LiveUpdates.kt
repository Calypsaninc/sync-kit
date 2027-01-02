package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncEvent
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPayload
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.SendChannel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.update
import kotlinx.serialization.json.Json

/**
 * Tells connected devices of each change as it is saved. A device only hears what is its person's own.
 *
 * Nothing is kept for a device that isn't connected: it asks [SyncAnswers] what it missed, each time it connects.
 */
class LiveUpdates(
    private val json: Json,
    /** How many changes may wait for a slow device. One that falls further behind is let go of, and fetches them instead. */
    private val mostWaiting: Int = 500,
) {
    private val listeners = MutableStateFlow(emptyMap<SendChannel<SyncFrame>, String>())

    internal val listening: Int get() = listeners.value.size

    init {
        require(mostWaiting > 0) { "There has to be room for a change, not $mostWaiting" }
    }

    /**
     * Everything that changes for [owner], the person who is signed in, for as long as it is collected. It begins with a
     * heartbeat, which says that nothing will be missed from then on. It ends when the device has fallen too far behind.
     */
    fun listen(owner: String): Flow<SyncFrame> =
        flow {
            val waiting = Channel<SyncFrame>(mostWaiting)
            listeners.update { it + (waiting to owner) }
            try {
                // Only now that it is listed, or a change saved in between would reach the device neither way.
                emit(control(SyncControl.Heartbeat))
                for (frame in waiting) emit(frame)
            } finally {
                listeners.update { it - waiting }
            }
        }

    /** The message that says that [event] happened to a row of [domain]. */
    internal fun <T : SyncPayload> frameOf(
        domain: ServedDomain<T>,
        event: SyncEvent<T>,
    ): SyncFrame =
        SyncFrame(
            domain = domain.key.name,
            revision = event.revision,
            json = json.encodeToString(SyncEvent.serializer(domain.key.serializer), event),
        )

    /** Tells every device of [owner]'s. It never waits for one. */
    internal fun tell(
        owner: String,
        frame: SyncFrame,
    ) {
        for ([waiting, listener] in listeners.value) {
            // What already waits is still delivered, and then the connection ends.
            if (listener == owner && waiting.trySend(frame).isFailure) waiting.close()
        }
    }

    /** Asks every device of [owner]'s to look for changes by itself. */
    internal fun askToLook(owner: String) = tell(owner, control(SyncControl.DataChanged))

    /** Asks every device there is to look for changes by itself. */
    internal fun askEverybodyToLook() =
        listeners.value.values
            .toSet()
            .forEach(::askToLook)

    private fun control(message: SyncControl) =
        SyncFrame(domain = SyncFrame.CONTROL, json = json.encodeToString(SyncControl.serializer(), message))
}
