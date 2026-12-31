package com.calypsan.synckit.contract

/**
 * Why something the kit asked for did not work.
 *
 * An app's own errors implement this, so the kit can act on a failure without knowing the app's features. All it needs
 * is the [meaning]; [code] is for logs and is stored with an edit that failed.
 */
interface SyncFailure {
    /** A stable name for this kind of failure, such as `SYNC_NOT_FOUND`. Never shown to the person using the app. */
    val code: String

    /** What the failure says about the edit that was being sent. */
    val meaning: FailureMeaning
}

/**
 * What a failure says about an edit that was being sent: whether it reached the server, and whether sending it again can
 * help. The question is always about the edit, not about how bad the failure is.
 */
enum class FailureMeaning(
    /** Whether the server may have made the change even though the send failed. */
    val mayHaveLanded: Boolean,
) {
    /**
     * It never reached the server, or was turned away before anyone looked at it: no connection, or a session that has
     * ended. The edit is kept and costs no attempt, however long this lasts.
     */
    NOT_DELIVERED(mayHaveLanded = false),

    /** It was sent, but the answer was lost. Sending it again is right only where repeating it does no harm. */
    NO_ANSWER(mayHaveLanded = true),

    /** The server, or the app itself, broke while handling it. Usually passes, so it is tried again a limited number of times. */
    SERVER_TROUBLE(mayHaveLanded = true),

    /** The server looked at it and said no, or is known to be unable to take it. Sending it again gets the same answer. */
    REFUSED(mayHaveLanded = false),

    /** The server answered, but this app can't read the answer. */
    UNREADABLE_ANSWER(mayHaveLanded = true),
}
