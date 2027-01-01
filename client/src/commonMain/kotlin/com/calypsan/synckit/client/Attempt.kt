package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** What [ask] comes to. An exception in the app's own code is a failure too, so that it doesn't end everything else. */
internal suspend fun <T> attempt(ask: suspend () -> SyncResult<T>): SyncResult<T> =
    try {
        ask()
    } catch (e: TimeoutCancellationException) {
        // The connection's own timeout, unless it is the caller that is being stopped.
        currentCoroutineContext().ensureActive()
        SyncResult.Failure(Thrown(e.name(), FailureMeaning.NO_ANSWER))
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        SyncResult.Failure(Thrown(e.name(), FailureMeaning.SERVER_TROUBLE))
    }

/** Whether nobody was there. Asking for something else could then take as long to find that out. */
internal fun FailureMeaning.isUnreached(): Boolean =
    this == FailureMeaning.NOT_DELIVERED || this == FailureMeaning.NO_ANSWER

/** How long to wait before the next try, after a wait of [last]: twice as long, or 5 seconds after the first failure. */
internal fun waitAfter(last: Duration?): Duration = if (last == null) 5.seconds else last * 2

/** The kind of error. Never its message, which may quote what somebody wrote. */
internal fun Exception.name(): String = this::class.simpleName ?: "Exception"

private data class Thrown(
    override val code: String,
    override val meaning: FailureMeaning,
) : SyncFailure
