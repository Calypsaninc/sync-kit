package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.supervisorScope
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * What [ask] comes to. An exception in the app's own code is a failure too, so that it doesn't end everything else.
 *
 * It runs in a coroutine of its own. So a connection that was cancelled from the other side, or ran out of time, is told
 * apart from the caller being stopped: only that ends the waiting, and is thrown on.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal suspend fun <T> attempt(ask: suspend () -> SyncResult<T>): SyncResult<T> =
    supervisorScope {
        val asking = async { ask() }
        asking.join()
        when (val end = asking.getCompletionExceptionOrNull()) {
            null -> asking.await()
            is CancellationException -> SyncResult.Failure(Thrown(end.name(), FailureMeaning.NO_ANSWER))
            is Exception -> SyncResult.Failure(Thrown(end.name(), FailureMeaning.SERVER_TROUBLE))
            else -> throw end
        }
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
