package com.calypsan.synckit.outbox

import kotlin.time.Instant

/** One thing an edit can be about: an [id] on the channel called [channel]. */
data class ItemRef(
    val channel: String,
    val id: String,
)

/** What an edit does to its item. [wire] is the name it is stored under. */
enum class EditKind(
    val wire: String,
) {
    CREATE("create"),
    UPDATE("update"),
    UPSERT("upsert"),
    DELETE("delete"),
}

/** Where a queued edit stands. [wire] is the name it is stored under. */
enum class EditState(
    val wire: String,
) {
    /** It is to be sent, now or once its wait is over. */
    WAITING("waiting"),

    /**
     * It is on its way. Only edits that must not be sent twice are marked so: one still marked when the next wave starts
     * was interrupted, by the app being closed for instance, and may have reached the server.
     */
    SENDING("sending"),

    /**
     * It can't be sent, because it waits for an item whose creation was given up. It waits again once that is sent again,
     * and goes if that is let go of. Until then the device keeps showing it.
     */
    SET_ASIDE("set_aside"),

    /** It is no longer sent. It is kept so the person can be told, and can send it again or let it go. */
    GIVEN_UP("given_up"),
}

/** An edit made on this device that the server has not accepted yet. */
data class QueuedEdit(
    val id: String,
    /** Who made it. It is only ever sent as them. */
    val owner: String,
    val item: ItemRef,
    val kind: EditKind,
    /** The edit itself, as JSON, in the form its channel declares. */
    val payload: String,
    /** When it was made. No two edits of one item share a time, so this is also their order. */
    val queuedAt: Instant,
    val state: EditState = EditState.WAITING,
    /** How many tries the server answered with trouble of its own. */
    val failures: Int = 0,
    /** The last try that counts for its wait: see [RetrySchedule]. */
    val lastTriedAt: Instant? = null,
    /** The code of the last failure, for logs and for the app's own wording. */
    val lastError: String? = null,
    /** Whether a try may have reached the server although no answer said so. Once true it stays true. */
    val mayHaveLanded: Boolean = false,
    /**
     * The ids of the queued edits that create what this one is about: its own item, and those it needs. It is sent once
     * they are all accepted. They were all made before it, so no two edits ever wait for each other.
     */
    val waitsFor: List<String> = [],
)

/**
 * An item to read from the server again, because an edit of it is over.
 *
 * If the edit was given up, the device still shows it, and nothing else would put that right: the item's revision has not
 * changed. If it was accepted, the device may have passed over somebody else's change while the edit was waiting. [requestId] names this request, so that settling it leaves a newer one alone.
 */
data class Repair(
    val owner: String,
    val item: ItemRef,
    val requestId: String,
)
