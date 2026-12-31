package com.calypsan.synckit.outbox

import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

/**
 * How long an edit waits after each try the server answered with trouble of its own. When the last wait is used up and
 * the next try fails too, the edit is given up.
 *
 * The waits are short at first, for trouble that is over in a moment. About 36 minutes in all, so an edit outlasts a
 * server that is restarting or being updated.
 */
class RetrySchedule(
    private val waits: List<Duration> = [2.seconds, 10.seconds, 1.minutes, 5.minutes, 30.minutes],
) {
    /** Whether an edit that has failed [failures] times is out of tries. */
    internal fun isUsedUp(failures: Int): Boolean = failures > waits.size

    /**
     * How long until [edit] is due; zero when it is due already. Worked out from the stored edit alone, so restarting the
     * app neither forgets a wait nor starts it over.
     */
    internal fun waitLeft(
        edit: QueuedEdit,
        now: Instant,
    ): Duration {
        val lastTriedAt = edit.lastTriedAt
        // A last try in the future means the device's clock was set back: nothing says how long ago it really was.
        if (edit.failures == 0 || lastTriedAt == null || lastTriedAt > now) return Duration.ZERO
        val wait = waits.getOrElse(edit.failures - 1) { return Duration.ZERO }
        return (wait - (now - lastTriedAt)).coerceAtLeast(Duration.ZERO)
    }

    internal companion object {
        /**
         * How soon a due edit is tried again when the server didn't answer. That costs no try, so its own wait never
         * grows, and without this it would be sent over and over.
         */
        val AFTER_NO_ANSWER: Duration = 1.minutes
    }
}
