package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncError
import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.Outbox
import com.calypsan.synckit.outbox.Wave
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.dropWhile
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

    private val live = LiveChanges(client, longestWait = every, look = { val _ = ask() })

    private val lastPass = MutableStateFlow<Pass?>(null)

    /** How often the app itself has asked for a pass: it may know that a connection is back. */
    private val calls = MutableStateFlow(0L)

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
     * If the server has a live connection to offer, its changes are here as they happen. The rest goes on as it would
     * without one, so losing it does no harm.
     *
     * If the server was restored from a backup, or has forgotten deletes the device may have missed, everything is read
     * again. Once a day the device compares what it has with the server, in case something went wrong unnoticed.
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
                launch { live.listen(calls, untilBack = ::awaitRecovery) }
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
        calls.update { it + 1 }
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
            // No limit to how long the waits get: the regular look at the server comes in between.
            wait = if (result is SyncResult.Failure) waitAfter(wait) else null
            val _ =
                withTimeoutOrNull(wait ?: Duration.INFINITE) {
                    receiveUntilNews(person = person, request = request, repairs = repairs)
                }
        }
    }

    /**
     * Brings in live changes as they come, until there is another request or repair than these. If it is stopped halfway
     * because a pass is due, that fetches what it had taken.
     */
    private suspend fun receiveUntilNews(
        person: String,
        request: Long,
        repairs: Long,
    ) {
        while (true) {
            val isNews =
                combine(requests, outbox.newRepairs, live.arrived) { nowAsked, nowOwed, arrived ->
                    (nowAsked != request || nowOwed != repairs).takeIf { it || arrived.isNotEmpty() }
                }.filterNotNull().first()
            if (isNews) return
            val changes = live.take().groupBy { it.domain }
            for (domain in domains) {
                val own = changes[domain.key.name] ?: continue
                val outcome = attempt { SyncResult.Success(client.receive(person, domain, own)) }
                if (outcome is SyncResult.Failure) {
                    val _ = ask()
                }
            }
        }
    }

    /** Waits until a pass has worked after one that didn't. */
    private suspend fun awaitRecovery() {
        val _ = lastPass.dropWhile { it?.result !is SyncResult.Failure }.first { it?.result is SyncResult.Success }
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

    /** Asks what changed and fetches it. Each domain that is then up to date is compared with the server's if that is due. */
    private suspend fun catchUp(person: String): SyncResult<Unit> {
        // What has come in so far is fetched now. It may also be from before the server was restored, or somebody else's.
        val _ = live.take()
        val changes =
            when (val answer = attempt { client.changes(person, domains) }) {
                is SyncResult.Failure -> return answer
                is SyncResult.Success -> answer.value
            }
        val followed = inEach(domains) { domain -> client.follow(person, domain, changes) }
        if (followed.values.any { it.isUnreached() }) return followed.trouble()
        val upToDate = followed.filterValues { it is SyncResult.Success }.keys.toList()
        val comparison =
            when (val different = attempt { SyncResult.Success(client.differing(person, upToDate)) }) {
                is SyncResult.Failure -> different
                is SyncResult.Success -> inEach(different.value) { domain -> client.putRight(person, domain) }.trouble()
            }
        return firstFailure(followed.trouble(), comparison)
    }

    /** What [work] comes to in each of [domains]. Trouble with one doesn't hold up the others, unless nobody was there. */
    private suspend fun inEach(
        domains: List<SyncDomain<*>>,
        work: suspend (SyncDomain<*>) -> SyncResult<Unit>,
    ): Map<SyncDomain<*>, SyncResult<Unit>> =
        buildMap {
            for (domain in domains) {
                val outcome = attempt { work(domain) }
                put(domain, outcome)
                if (outcome.isUnreached()) break
            }
        }

    private companion object {
        val FETCHES_FIRST_FOR = 10.seconds
        val AFTER_QUEUE_TROUBLE = 1.minutes
    }
}

private fun SyncResult<*>.isUnreached(): Boolean = this is SyncResult.Failure && failure.meaning.isUnreached()

/** The first failure, if there is one. That the server doesn't have a domain is none. */
private fun Map<SyncDomain<*>, SyncResult<Unit>>.trouble(): SyncResult<Unit> =
    values.firstOrNull { it is SyncResult.Failure && it.failure !is SyncError.UnknownDomain }
        ?: SyncResult.Success(Unit)

private fun firstFailure(
    one: SyncResult<Unit>,
    other: SyncResult<Unit>,
): SyncResult<Unit> = if (one is SyncResult.Failure) one else other

/** Whether the server said anything to any of the edits. */
private fun Wave.wasAnswered(): Boolean = sent.isNotEmpty() || troubled > 0 || givenUp > 0

/** Whether another wave could send more at once: an edit that is out of the way lets the one behind it go. */
private fun Wave.gotSomewhere(): Boolean = stillWaiting > 0 && (sent.isNotEmpty() || givenUp > 0)
