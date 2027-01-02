package com.calypsan.synckit.contract

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/**
 * What a sync server says no to. Each is a refusal: asking again the same way gets the same answer.
 *
 * They carry no sentence for the person using the app; the app words its own.
 *
 * Stable `@SerialName` discriminators: renames are wire breaks.
 */
@Serializable
sealed interface SyncError : SyncFailure {
    /** The id the server logged this request under. */
    val correlationId: String?

    /** Technical detail for logs. */
    val debugInfo: String?

    override val meaning: FailureMeaning get() = FailureMeaning.REFUSED

    /** The row asked for does not exist, or the caller may not know that it does. */
    @Serializable
    @SerialName("SyncError.NotFound")
    data class NotFound(
        val domain: String,
        val entityId: String,
        override val correlationId: String? = null,
        override val debugInfo: String? = null,
    ) : SyncError {
        override val code: String get() = "SYNC_NOT_FOUND"
    }

    /** The row was deleted, and what was deleted stays deleted: an edit of it is too late. */
    @Serializable
    @SerialName("SyncError.Deleted")
    data class Deleted(
        val domain: String,
        val entityId: String,
        override val correlationId: String? = null,
        override val debugInfo: String? = null,
    ) : SyncError {
        override val code: String get() = "SYNC_DELETED"
    }

    /** This server does not have the domain, usually because it is older or newer than the app. The app skips it. */
    @Serializable
    @SerialName("SyncError.UnknownDomain")
    data class UnknownDomain(
        val domain: String,
        override val correlationId: String? = null,
        override val debugInfo: String? = null,
    ) : SyncError {
        override val code: String get() = "SYNC_UNKNOWN_DOMAIN"
    }

    /**
     * More ids than the server serves in one call. The caller asks again in chunks of [maxIds]. The server never shortens
     * the list by itself, because the ids left out would read as rows that are gone.
     */
    @Serializable
    @SerialName("SyncError.TooManyIds")
    data class TooManyIds(
        val requested: Int,
        val maxIds: Int,
        override val correlationId: String? = null,
        override val debugInfo: String? = null,
    ) : SyncError {
        override val code: String get() = "SYNC_TOO_MANY_IDS"
    }

    /** The server can't look up rows of [domain] by [match]. */
    @Serializable
    @SerialName("SyncError.UnsupportedMatch")
    data class UnsupportedMatch(
        val domain: String,
        val match: TargetedMatch,
        override val correlationId: String? = null,
        override val debugInfo: String? = null,
    ) : SyncError {
        override val code: String get() = "SYNC_UNSUPPORTED_MATCH"
    }
}
