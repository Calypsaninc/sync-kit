package com.calypsan.synckit.contract

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * One sync-firehose frame — one change, or one control message, on the live stream. [json] is the body exactly as the server serialized it (a domain
 * [SyncEvent] or a control message); the client dispatcher decodes it with the domain handler's
 * serializer.
 */
@Serializable
data class SyncFrame(
    /** Domain name (`"notes"`, `"tags"`, …) or [CONTROL] for out-of-band control frames. */
    @SerialName("domain") val domain: String,
    /** Monotonic revision (the resume cursor); null for control frames. */
    val revision: Long? = null,
    /** The frame body: a domain [SyncEvent] or a control message, as JSON text. */
    val json: String,
) {
    companion object {
        /** The [domain] value for out-of-band control frames. */
        const val CONTROL = "control"
    }
}
