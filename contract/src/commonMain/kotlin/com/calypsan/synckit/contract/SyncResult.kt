package com.calypsan.synckit.contract

/**
 * The outcome of something that can fail. It stays inside one process: how a failure crosses the network is up to the
 * app's connection. Cancellation is never a failure; it is always thrown on.
 */
sealed interface SyncResult<out T> {
    /** It worked, and gave [value]. */
    data class Success<T>(
        val value: T,
    ) : SyncResult<T>

    /** It did not work, because of [failure]. */
    data class Failure(
        val failure: SyncFailure,
    ) : SyncResult<Nothing>
}
