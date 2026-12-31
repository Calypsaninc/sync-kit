package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Instant

/**
 * The edits made on this device that the server has not accepted yet, and the rules for getting them there.
 *
 * - An edit is saved together with the change it makes on the device, so neither exists without the other.
 * - Edits of one item are sent in the order they were made, one at a time. Different items don't wait for each other.
 * - Being offline costs an edit nothing. Only an answer from the server uses up a try: see [FailureMeaning].
 * - An edit that must not be sent twice is never sent again by itself once it may have reached the server.
 * - An edit that is given up stays until the person sends it again or lets it go, or 30 days pass, and its item is owed
 *   a [Repair].
 * - An edit is only ever sent as the person who made it. With nobody signed in, nothing is sent.
 *
 * It never starts anything by itself: the app calls [sendWave] when [newWork] ticks, when a connection comes back, and
 * after [Wave.retryIn].
 */
class Outbox(
    private val store: OutboxStore,
    channels: List<OutboxChannel<*>>,
    private val sender: EditSender,
    private val json: Json,
    private val clock: Clock,
    private val newId: () -> String,
    private val retries: RetrySchedule = RetrySchedule(),
) {
    private val channels: Map<String, OutboxChannel<*>> = channels.associateBy { it.name }

    // One wave at a time: two that both read the queue before either removed what it sent would send it twice.
    private val waves = Mutex()

    private val owner = MutableStateFlow<String?>(null)

    // A new edit is reason to try its item's waiting one at once: it has to go first, and the person is right there.
    private val editedSinceLastWave = MutableStateFlow(emptySet<ItemRef>())

    init {
        require(this.channels.size == channels.size) { "Two channels share a name: ${channels.map { it.name }}" }
    }

    /** Ticks when there is something new to send. Only a change means anything, not the number. */
    val newWork: StateFlow<Long>
        field = MutableStateFlow(0L)

    /** Ticks when an item is owed a repair, or one it is owed no longer has to wait for an edit. A repair owed from before the app started counts from the first value. */
    val newRepairs: StateFlow<Long>
        field = MutableStateFlow(0L)

    /**
     * Says who is signed in, before anything is sent. Edits and repairs of anybody else are removed. Null pauses sending
     * and removes nothing, so signing out and in again as the same person loses no edit.
     */
    suspend fun signedInAs(person: String?) {
        owner.value = person
        if (person == null) return
        store.deleteAllExcept(person)
        newWork.tick()
    }

    /**
     * Makes an edit: runs [onDevice], which changes the app's own tables, and queues [edit] in the same transaction.
     * Returns the queued edit's id. If anything throws, neither has happened.
     *
     * With [replacesQueued], [edit] takes the place of those of the same kind already queued for the item, given-up ones
     * included. Only for an edit that holds the item's whole state, where an earlier one has nothing left to say.
     *
     * Don't call it inside a transaction of your own: [newWork] would tick before that commits, and the wave it starts
     * would not find the edit.
     */
    suspend fun <T : Any> edit(
        person: String,
        channel: OutboxChannel<T>,
        itemId: String,
        edit: T,
        kind: EditKind,
        replacesQueued: Boolean = false,
        onDevice: suspend () -> Unit,
    ): String {
        require(channels[channel.name] === channel) { "'${channel.name}' is not one of this outbox's channels" }
        require(kind in channel.kinds) { "'${channel.name}' does not take $kind edits" }
        val item = ItemRef(channel.name, itemId)
        val id = newId()
        val payload = json.encodeToString(channel.serializer, edit)
        store.inTransaction {
            onDevice()
            val earlier = store.editsOf(person, item)
            if (replacesQueued) earlier.filter { it.kind == kind }.forEach { store.delete(it.id) }
            val justAfter = earlier.lastOrNull()?.let { it.queuedAt + 1.milliseconds }
            store.add(
                QueuedEdit(
                    id = id,
                    owner = person,
                    item = item,
                    kind = kind,
                    payload = payload,
                    queuedAt = laterOf(clock.now(), justAfter),
                ),
            )
        }
        editedSinceLastWave.update { it + item }
        newWork.tick()
        return id
    }

    /**
     * Whether an edit of [item] is still to be sent, or on its way. While it is, the server's version of the item must not replace what
     * the device shows.
     */
    suspend fun isWaiting(item: ItemRef): Boolean {
        val person = owner.value ?: return false
        return store.editsOf(person, item).any { it.state != EditState.GIVEN_UP }
    }

    /** The edits still to be sent, oldest first. */
    fun waiting(): Flow<List<QueuedEdit>> = watch(EditState.WAITING)

    /** The edits given up, oldest first. */
    fun givenUp(): Flow<List<QueuedEdit>> = watch(EditState.GIVEN_UP)

    @OptIn(ExperimentalCoroutinesApi::class)
    private fun watch(state: EditState): Flow<List<QueuedEdit>> =
        owner.flatMapLatest { person -> if (person == null) flowOf([]) else store.watch(person, state) }

    /** Sends a given-up edit again, with all its tries back. */
    suspend fun retry(editId: String) {
        store.inTransaction {
            val edit = store.find(editId)
            if (edit?.state == EditState.GIVEN_UP) {
                store.update(edit.copy(state = EditState.WAITING, failures = 0, lastError = null))
            }
        }
        newWork.tick()
    }

    /** Lets an edit go for good. Its item is owed a repair, because the device still shows the edit. */
    suspend fun dismiss(editId: String) {
        store.inTransaction {
            val edit = store.find(editId)
            if (edit != null) {
                store.delete(editId)
                owe(edit)
            }
        }
        newRepairs.tick()
        // Edits of the same item may have been waiting behind it.
        newWork.tick()
    }

    /**
     * The items to read from the server again. Leave one alone while [isWaiting] says an edit of it is on its way, and
     * call [settle] once it has been read.
     */
    suspend fun repairs(): List<Repair> = owner.value?.let { store.repairs(it) }.orEmpty()

    /** Marks [repair] done. One asked for since then stays. */
    suspend fun settle(repair: Repair) {
        store.deleteRepair(repair)
    }

    /**
     * Sends the oldest waiting edit of each item, one after the other, and returns what came of it. Call it again while
     * it gets somewhere and edits are left.
     *
     * An edit whose wait isn't over is passed over, and so are those behind it. With [ignoringWaits], for when there is
     * reason to think the server is well again, it is tried all the same. If that fails too it costs no try, so a
     * connection that comes and goes can't use them up.
     */
    suspend fun sendWave(ignoringWaits: Boolean = false): Wave =
        waves.withLock {
            val person = owner.value ?: return@withLock Wave()
            forgetExpired(person)
            val interrupted = giveUpInterrupted(person)
            val justEdited = editedSinceLastWave.getAndUpdate { emptySet() }
            val startedAt = clock.now()
            val [later, now] =
                store.edits(person, EditState.WAITING).distinctBy { it.item }.partition {
                    !ignoringWaits && it.item !in justEdited && retries.waitLeft(it, startedAt) > Duration.ZERO
                }
            val outcomes = now.mapNotNull { edit -> sendOne(person, edit.id)?.let { edit to it } }
            val failed = outcomes.filter { [_, outcome] -> outcome != Outcome.SENT }
            val sent = outcomes.filter { [_, outcome] -> outcome == Outcome.SENT }.map { [edit, _] -> edit.item }
            if (store.repairs(person).any { it.item in sent }) newRepairs.tick()
            Wave(
                sent = sent,
                unanswered = failed.count { [_, outcome] -> outcome == Outcome.UNANSWERED },
                troubled = failed.count { [_, outcome] -> outcome == Outcome.TROUBLED },
                givenUp = interrupted + failed.count { [_, outcome] -> outcome == Outcome.GIVEN_UP },
                stillWaiting = store.edits(person, EditState.WAITING).size,
                retryIn = retryIn(later.map { it to Outcome.TROUBLED } + failed),
            )
        }

    /** Sends the edit called [id], or returns null when it is no longer there to send, or [person] has signed out. */
    private suspend fun sendOne(
        person: String,
        id: String,
    ): Outcome? {
        // Asked again as its turn comes: the wave may have been busy for a while with the ones before it.
        val edit = store.find(id)?.takeIf { it.state == EditState.WAITING && owner.value == person } ?: return null
        // Noted before it leaves, or an app closed before the answer would not know it ever went.
        if (!edit.isSafeToRepeat()) store.update(edit.copy(state = EditState.SENDING))
        val failure =
            try {
                (sender.send(edit) as? SyncResult.Failure)?.failure
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // Never a reason to lose the edit, or to hold up the others.
                Thrown(e::class.simpleName ?: "Exception")
            }
        // The answer is here, so it is kept even if the wave is being cancelled.
        return withContext(NonCancellable) {
            if (failure == null) {
                store.delete(id)
                return@withContext Outcome.SENT
            }
            val outcome =
                store.inTransaction {
                    // Read once more: it may have been let go of or replaced while it was on its way.
                    store.find(id)?.let { current -> record(current.copy(state = EditState.WAITING), failure) }
                }
            if (outcome == Outcome.GIVEN_UP) newRepairs.tick()
            outcome
        }
    }

    /** Gives up the edits an earlier wave was sending when it was stopped, and returns how many there were. */
    private suspend fun giveUpInterrupted(person: String): Int {
        val interrupted = store.edits(person, EditState.SENDING)
        for (edit in interrupted) {
            store.inTransaction {
                val _ = giveUp(edit.copy(lastError = INTERRUPTED, lastTriedAt = clock.now(), mayHaveLanded = true))
            }
        }
        if (interrupted.isNotEmpty()) newRepairs.tick()
        return interrupted.size
    }

    private fun QueuedEdit.isSafeToRepeat(): Boolean = channels[item.channel]?.isSafeToRepeat == true

    private suspend fun record(
        edit: QueuedEdit,
        failure: SyncFailure,
    ): Outcome {
        val now = clock.now()
        val noted =
            edit.copy(
                lastError = failure.code,
                mayHaveLanded = edit.mayHaveLanded || failure.meaning.mayHaveLanded,
            )
        if (failure.meaning.mayHaveLanded && !edit.isSafeToRepeat()) return giveUp(noted.copy(lastTriedAt = now))
        return when (failure.meaning) {
            FailureMeaning.NOT_DELIVERED, FailureMeaning.NO_ANSWER -> {
                keep(noted, now)
            }

            FailureMeaning.SERVER_TROUBLE -> {
                spendTry(noted, now)
            }

            FailureMeaning.REFUSED, FailureMeaning.UNREADABLE_ANSWER -> {
                giveUp(noted.copy(lastTriedAt = now))
            }
        }
    }

    private suspend fun keep(
        edit: QueuedEdit,
        now: Instant,
    ): Outcome {
        // An edit already waiting because of earlier trouble goes on with that wait.
        store.update(if (edit.failures == 0) edit.copy(lastTriedAt = now) else edit)
        return Outcome.UNANSWERED
    }

    private suspend fun spendTry(
        edit: QueuedEdit,
        now: Instant,
    ): Outcome {
        if (retries.waitLeft(edit, now) > Duration.ZERO) {
            store.update(edit)
            return Outcome.TROUBLED
        }
        val spent = edit.copy(failures = edit.failures + 1, lastTriedAt = now)
        if (retries.isUsedUp(spent.failures)) return giveUp(spent)
        store.update(spent)
        return Outcome.TROUBLED
    }

    private suspend fun giveUp(edit: QueuedEdit): Outcome {
        store.update(edit.copy(state = EditState.GIVEN_UP))
        owe(edit)
        return Outcome.GIVEN_UP
    }

    private suspend fun owe(edit: QueuedEdit) = store.saveRepair(Repair(edit.owner, edit.item, newId()))

    private suspend fun forgetExpired(person: String) {
        val cutoff = clock.now() - KEEPS_GIVEN_UP_FOR
        store.edits(person, EditState.GIVEN_UP).filter { (it.lastTriedAt ?: it.queuedAt) < cutoff }.forEach {
            store.delete(it.id)
        }
    }

    /** How long until the first of [edits] that failed at some point is worth another try. */
    private suspend fun retryIn(edits: List<Pair<QueuedEdit, Outcome>>): Duration? {
        val now = clock.now()
        return edits
            .mapNotNull { [edit, outcome] -> store.find(edit.id)?.let { it to outcome } }
            .filter { [edit, _] -> edit.state == EditState.WAITING && edit.failures > 0 }
            .minOfOrNull { [edit, outcome] ->
                val wait = retries.waitLeft(edit, now)
                if (outcome == Outcome.UNANSWERED && wait == Duration.ZERO) RetrySchedule.AFTER_NO_ANSWER else wait
            }
    }

    private enum class Outcome { SENT, UNANSWERED, TROUBLED, GIVEN_UP }

    private class Thrown(
        override val code: String,
    ) : SyncFailure {
        override val meaning = FailureMeaning.SERVER_TROUBLE
    }

    private companion object {
        val KEEPS_GIVEN_UP_FOR = 30.days

        /** The code of an edit whose sending was cut short. */
        const val INTERRUPTED = "SEND_INTERRUPTED"
    }
}

private fun MutableStateFlow<Long>.tick() = update { it + 1 }

private fun laterOf(
    one: Instant,
    other: Instant?,
): Instant = if (other == null) one else maxOf(one, other)
