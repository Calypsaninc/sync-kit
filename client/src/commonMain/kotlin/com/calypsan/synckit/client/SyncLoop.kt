package com.calypsan.synckit.client

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.flow.updateAndGet
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * Keeps the device up to date for as long as the app wants it to: it runs the [client] when there is reason to.
 *
 * It does one thing at a time. What is asked for meanwhile waits, and is then done together.
 *
 * Use one for the whole app, so that nothing else calls the [client] at the same time.
 */
class SyncLoop(
    private val client: SyncClient,
    private val outbox: Outbox,
    /** Everything the app syncs, in the order it should arrive. */
    private val domains: List<SyncDomain<*>>,
    /** How often to ask the server what changed when nothing else gives a reason to. */
    private val every: Duration = 15.minutes,
) {
    // One at a time: after a change of account, the one before may still be stopping.
    private val runs = Mutex()

    private val requests = MutableStateFlow(0L)

    private val lastPass = MutableStateFlow<Pass?>(null)

    /** A pass that asked what changed, begun when there had been [request] requests. */
    private data class Pass(
        val request: Long,
        val result: SyncResult<Unit>,
    )

    /**
     * Keeps [person]'s copy up to date until it is cancelled. Start it once [Outbox.signedInAs] has been told who that is.
     *
     * It asks the server what changed at once, then after each [syncNow], and regularly. Items whose edit is over are
     * read as soon as that happens. What didn't work is tried again after 5 seconds, then after longer and longer. Call
     * [syncNow] when a connection comes back, so that it doesn't wait for that.
     */
    suspend fun run(person: String): Nothing =
        runs.withLock {
            coroutineScope {
                launch {
                    while (true) {
                        delay(every)
                        requests.tick()
                    }
                }
                keepUp(person)
            }
        }

    /**
     * Brings the device up to date now, and returns how that went. Only a pass that began after this call counts, so on
     * success everything the server had by then is here.
     *
     * It waits for as long as nothing [run]s.
     */
    suspend fun syncNow(): SyncResult<Unit> {
        val mine = requests.updateAndGet { it + 1 }
        return lastPass.filterNotNull().first { it.request >= mine }.result
    }

    private suspend fun keepUp(person: String): Nothing {
        var answered: Long? = null
        var wait: Duration? = null
        while (true) {
            // Read before the work: what comes in during it is not covered by it.
            val request = requests.value
            val repairs = outbox.newRepairs.value
            val isFull = request != answered || wait != null
            val readAgain = attempt { client.readAgain(person, domains) }
            val result = if (isFull) firstFailure(readAgain, catchUp(person)) else readAgain
            if (isFull) {
                lastPass.value = Pass(request, result)
                answered = request
            }
            wait = if (result is SyncResult.Failure) waitAfter(wait) else null
            waitForNews(request, repairs, atMost = wait ?: Duration.INFINITE)
        }
    }

    /** Waits until there is another request or repair than these. */
    private suspend fun waitForNews(
        request: Long,
        repairs: Long,
        atMost: Duration,
    ) {
        val _ =
            withTimeoutOrNull(atMost) {
                combine(requests, outbox.newRepairs) { nowAsked, nowOwed -> nowAsked != request || nowOwed != repairs }
                    .first { it }
            }
    }

    /** Doubles each time. The regular look at the server sees to it that no wait gets longer than that. */
    private fun waitAfter(last: Duration?): Duration = if (last == null) FIRST_WAIT else last * 2

    /** Asks what changed and fetches it. Trouble with one domain doesn't hold up the others, but it is reported. */
    private suspend fun catchUp(person: String): SyncResult<Unit> {
        val changed =
            when (val answer = attempt { client.changed(person, domains) }) {
                is SyncResult.Failure -> return answer
                is SyncResult.Success -> answer.value
            }
        var result: SyncResult<Unit> = SyncResult.Success(Unit)
        for (domain in changed) {
            val outcome = attempt { client.catchUp(person, domain) }
            if (outcome !is SyncResult.Failure || outcome.failure is SyncError.UnknownDomain) continue
            result = firstFailure(result, outcome)
            // Nobody is there, and each of the others could take as long to find that out.
            if (outcome.failure.meaning.isUnreached()) break
        }
        return result
    }

    /** What [ask] comes to. An exception in the app's own code ends neither the loop nor the app. */
    private suspend fun <T> attempt(ask: suspend () -> SyncResult<T>): SyncResult<T> =
        try {
            ask()
        } catch (e: TimeoutCancellationException) {
            // The connection's own timeout, unless it is the loop that is being stopped.
            currentCoroutineContext().ensureActive()
            SyncResult.Failure(Thrown(e.name(), FailureMeaning.NO_ANSWER))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            SyncResult.Failure(Thrown(e.name(), FailureMeaning.SERVER_TROUBLE))
        }

    private data class Thrown(
        override val code: String,
        override val meaning: FailureMeaning,
    ) : SyncFailure

    private companion object {
        val FIRST_WAIT = 5.seconds
    }
}

private fun firstFailure(
    one: SyncResult<Unit>,
    other: SyncResult<Unit>,
): SyncResult<Unit> = if (one is SyncResult.Failure) one else other

private fun FailureMeaning.isUnreached(): Boolean =
    this == FailureMeaning.NOT_DELIVERED || this == FailureMeaning.NO_ANSWER

private fun MutableStateFlow<Long>.tick() = update { it + 1 }
