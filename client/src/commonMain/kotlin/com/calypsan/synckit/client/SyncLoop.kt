package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.Wave
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.updateAndGet
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * Keeps the device and the server up to date with each other for as long as the app wants it to: it runs the [client] and
 * sends what is in the [outbox] when there is reason to.
 *
 * It fetches one thing at a time. What is asked for meanwhile waits, and is then done together. Sending goes on beside it,
 * so that a long first sync doesn't hold up an edit.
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
    init {
        require(every.isPositive()) { "The time between two looks has to be more than $every" }
    }

    // One at a time: after a change of account, the one before may still be stopping.
    private val runs = Mutex()

    private val requests = MutableStateFlow(0L)

    private val lastPass = MutableStateFlow<Pass?>(null)

    /** A pass that asked what changed, begun when there had been [request] requests. */
    private data class Pass(
        /** Tells two passes with the same outcome apart. */
        val number: Long,
        val request: Long,
        val result: SyncResult<Unit>,
    ) {
        /** Whether the server is out of reach going by this. Other trouble leaves that as it [was]. */
        fun isCutOff(was: Boolean): Boolean =
            result is SyncResult.Failure && (was || result.failure.meaning.isUnreached())
    }

    /**
     * Keeps [person]'s copy up to date until it is cancelled. Start it once [Outbox.signedInAs] has been told who that is.
     *
     * It asks the server what changed at once, then after each [syncNow], and regularly. Items whose edit is over are
     * read as soon as that happens. What didn't work is tried again after 5 seconds, then after longer and longer. Call
     * [syncNow] when a connection comes back, so that it doesn't wait for that.
     *
     * An edit is sent as soon as it is made. At the start, and after the server could not be reached, what is new is
     * fetched first, unless that takes more than 10 seconds.
     */
    suspend fun run(person: String): Nothing =
        runs.withLock {
            coroutineScope {
                launch {
                    while (true) {
                        delay(every)
                        val _ = ask()
                    }
                }
                val first = ask()
                launch { keepSending(first) }
                keepUp(person)
            }
        }

    /**
     * Brings the device up to date now, and returns how that went. Only a pass that began after this call counts, so on
     * success everything the server had by then is here. It says nothing about edits still to be sent.
     *
     * It waits for as long as nothing [run]s.
     */
    suspend fun syncNow(): SyncResult<Unit> {
        val mine = ask()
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
                lastPass.value = Pass(number = (lastPass.value?.number ?: 0) + 1, request = request, result = result)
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

    /** Asks for a pass. Only one that answers this request or a later one counts. */
    private fun ask(): Long = requests.updateAndGet { it + 1 }

    /** Sends edits as they come. The first time, once the [first] request for a pass is answered. */
    private suspend fun keepSending(first: Long): Nothing {
        // Nobody knows yet whether the server can be reached.
        var isCutOff = true
        // Whether edits still wait because of trouble from before the server was gone.
        var isRetryDue = true
        var hasSent = false
        awaitPass(first)
        while (true) {
            // Read before the work: what comes in during it is not covered by it.
            val work = outbox.newWork.value
            val pass = lastPass.value
            val ignoringWaits = isRetryDue && (hasSent || pass?.result is SyncResult.Success)
            val wave = sendWave(ignoringWaits)
            if (wave == null) {
                delay(AFTER_QUEUE_TROUBLE)
                continue
            }
            hasSent = wave.sent.isNotEmpty()
            val wasCutOff = isCutOff
            isCutOff =
                when {
                    wave.unanswered > 0 -> true

                    wave.wasAnswered() -> false

                    // Nothing was tried, so only the pass can tell.
                    else -> pass != null && pass.isCutOff(wasCutOff)
                }
            isRetryDue = isCutOff || (isRetryDue && !ignoringWaits)
            // Only the first time, or the two would keep each other going while fetching works and sending doesn't.
            if (wave.unanswered > 0 && !wasCutOff) {
                awaitPass(ask())
                continue
            }
            if (wave.gotSomewhere()) continue
            val _ =
                withTimeoutOrNull(wave.retryIn ?: Duration.INFINITE) {
                    combine(outbox.newWork, lastPass) { newWork, newPass -> newWork != work || newPass != pass }
                        .first { it }
                }
            if (isCutOff && lastPass.value == pass) awaitPass(ask())
        }
    }

    /** Waits until [request] is answered, but not so long that an edit is held up by a long pass. */
    private suspend fun awaitPass(request: Long) {
        val _ = withTimeoutOrNull(FETCHES_FIRST_FOR) { lastPass.filterNotNull().first { it.request >= request } }
    }

    /** Null if the queue itself can't be read or written, such as when the device is full. */
    private suspend fun sendWave(ignoringWaits: Boolean): Wave? =
        when (val outcome = attempt { SyncResult.Success(outbox.sendWave(ignoringWaits)) }) {
            is SyncResult.Success -> outcome.value
            is SyncResult.Failure -> null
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
            if (outcome.failure.meaning.isUnreached()) break
        }
        return result
    }

    private companion object {
        val FIRST_WAIT = 5.seconds
        val FETCHES_FIRST_FOR = 10.seconds
        val AFTER_QUEUE_TROUBLE = 1.minutes
    }
}

private fun firstFailure(
    one: SyncResult<Unit>,
    other: SyncResult<Unit>,
): SyncResult<Unit> = if (one is SyncResult.Failure) one else other

/** Whether the server said anything to any of the edits. */
private fun Wave.wasAnswered(): Boolean = sent.isNotEmpty() || troubled > 0 || givenUp > 0

/** Whether another wave could send more at once: an edit that is out of the way lets the one behind it go. */
private fun Wave.gotSomewhere(): Boolean = stillWaiting > 0 && (sent.isNotEmpty() || givenUp > 0)
