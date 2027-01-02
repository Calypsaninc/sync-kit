package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.Job
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes

/** Keeps a live connection open, and holds the changes that come in until there is time for them. */
internal class LiveChanges(
    private val client: SyncClient,
    private val longestWait: Duration,
    /** Asks for a look at what the server has. */
    private val look: () -> Unit,
) {
    /** The changes that came in and have not been taken, oldest first. */
    val arrived: StateFlow<List<SyncFrame>>
        field = MutableStateFlow(emptyList<SyncFrame>())

    /** Gives what came in, which is then no longer here. */
    fun take(): List<SyncFrame> = arrived.getAndUpdate { [] }

    /**
     * Listens, and connects again each time the connection goes: after longer and longer waits, or as soon as [untilBack]
     * returns or [calls] changes, even if that was while the last connection was still taken to be there. Returns if the
     * server has no live connection to offer.
     */
    suspend fun listen(
        calls: StateFlow<Long>,
        untilBack: suspend () -> Unit,
    ) {
        var wait: Duration? = null
        while (true) {
            val before = calls.value
            val end = stayConnected()
            if (end == End.NOT_OFFERED) return
            // Whatever ended it may keep the server from being reached at all, and a look finds that out.
            if (end != End.NEVER_LISTENED) look()
            wait = waitAfter(if (end == End.AFTER_A_WHILE) null else wait).coerceAtMost(longestWait)
            val called = calls.filter { it != before }.map {}
            val _ = withTimeoutOrNull(wait) { merge(called, flow { emit(untilBack()) }).first() }
        }
    }

    private enum class End { NOT_OFFERED, NEVER_LISTENED, SOON, AFTER_A_WHILE }

    private suspend fun stayConnected(): End =
        coroutineScope {
            var isOffered = true
            var lasting: Job? = null
            val _ =
                attempt {
                    val connection = client.live()
                    isOffered = connection != null
                    connection?.collect { frame ->
                        if (lasting == null) {
                            lasting = launch { delay(A_WHILE) }
                            // Only now, or a change made between the look and the listening would be missed.
                            look()
                        }
                        accept(frame)
                    }
                    SyncResult.Success(Unit)
                }
            val end =
                when {
                    !isOffered -> End.NOT_OFFERED
                    lasting == null -> End.NEVER_LISTENED
                    lasting.isCompleted -> End.AFTER_A_WHILE
                    else -> End.SOON
                }
            lasting?.cancel()
            end
        }

    private fun accept(frame: SyncFrame) {
        if (frame.domain == SyncFrame.CONTROL) {
            if (client.isReasonToLook(frame)) look()
            return
        }
        val before = arrived.getAndUpdate { if (it.size < MOST_WAITING) it + frame else [] }
        if (before.size >= MOST_WAITING) look()
    }

    private companion object {
        /** A connection that held this long was a good one. */
        val A_WHILE = 1.minutes

        /** More than this are dropped and fetched instead. */
        const val MOST_WAITING = 1_000
    }
}
