package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import com.calypsan.synckit.contract.SyncFailure
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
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
 * - An edit that needs another item waits until the server has that item, and is set aside if creating it is given up.
 * - Being offline costs an edit nothing. Only an answer from the server uses up a try: see [FailureMeaning].
 * - An edit that must not be sent twice is never sent again by itself once it may have reached the server.
 * - An edit that is given up stays until the person sends it again or lets it go. A change or a delete also goes after 30
 *   days; one that would have made its item never does.
 * - Once an edit is accepted, given up or let go, its item is owed a [Repair]: the device has to read it again.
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

    // One sign-in at a time, or the clean-up of an earlier one could remove what the next person has just made.
    private val signIns = Mutex()

    // A new edit is reason to try its item's waiting one at once: it has to go first, and the person is right there.
    private val editedSinceLastWave = MutableStateFlow(emptySet<ItemRef>())

    init {
        require(this.channels.size == channels.size) { "Two channels share a name: ${channels.map { it.name }}" }
    }

    /** Ticks when there is something new to send. Only a change means anything, not the number. */
    val newWork: StateFlow<Long>
        field = MutableStateFlow(0L)

    /** Ticks when an item is owed a repair. Signing in ticks it too, for
     * repairs from before the app started. */
    val newRepairs: StateFlow<Long>
        field = MutableStateFlow(0L)

    /**
     * Says who is signed in, before anything is sent. Edits and repairs of anybody else are removed. Null pauses sending
     * and removes nothing, so signing out and in again as the same person loses no edit.
     */
    suspend fun signedInAs(person: String?) {
        signIns.withLock {
            owner.value = person
            if (person == null) return
            store.deleteAllExcept(person)
        }
        newWork.tick()
        newRepairs.tick()
    }

    /**
     * Makes an edit: runs [onDevice], which changes the app's own tables, and queues [edit] in the same transaction.
     * Returns the queued edit's id. If anything throws, neither has happened.
     *
     * With [replacesQueued], [edit] takes the place of those of the same kind already queued for the item, given-up ones
     * included. Only for an edit that holds the item's whole state, where an earlier one has nothing left to say.
     * A creation can't be replaced, because other edits may wait for it. While it is still to be sent, change the item
     * with an update after it. Once it is refused, [dismiss] it and make the item again, with what depended on it.
     *
     * To delete an item, use [delete].
     *
     * [needs] names the items the server must have first, such as the list a new entry belongs to. Those whose
     * [EditKind.CREATE] is still queued are waited for; the others are taken to be there already. An edit always waits
     * for the creation of its own item.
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
        needs: List<ItemRef> = [],
        onDevice: suspend () -> Unit,
    ): String {
        require(channels[channel.name] === channel) { "'${channel.name}' is not one of this outbox's channels" }
        require(kind in channel.kinds) { "'${channel.name}' does not take $kind edits" }
        require(!replacesQueued || kind != EditKind.CREATE) { "A queued creation can't be replaced" }
        require(kind != EditKind.DELETE) { "Use delete, which also removes what is queued about the item" }
        val item = ItemRef(channel.name, itemId)
        val id = newId()
        val payload = json.encodeToString(channel.serializer, edit)
        store.inTransaction {
            onDevice()
            val earlier = store.editsOf(person, item)
            if (replacesQueued) earlier.filter { it.kind == kind }.forEach { store.delete(it.id) }
            val creations = (needs + item).distinct().flatMap { creationsOf(person, it) }
            val justAfter = earlier.lastOrNull()?.let { it.queuedAt + 1.milliseconds }
            store.add(
                QueuedEdit(
                    id = id,
                    owner = person,
                    item = item,
                    kind = kind,
                    payload = payload,
                    queuedAt = laterOf(now(), justAfter),
                    state = if (creations.any { it.isStuck() }) EditState.SET_ASIDE else EditState.WAITING,
                    waitsFor = creations.map { it.id },
                ),
            )
        }
        editedSinceLastWave.update { it + item + needs }
        newWork.tick()
        return id
    }

    /**
     * Deletes an item: runs [onDevice], which removes it from the app's own tables, and queues [edit] in the same
     * transaction, in place of everything else queued about the item. Edits that wait for its creation go too. Returns
     * the id of the queued delete.
     *
     * Returns null when there is nothing to tell the server: it never had the item, or a delete is queued already.
     *
     * The server may be asked to delete something it doesn't have, and must accept that.
     */
    suspend fun <T : Any> delete(
        person: String,
        channel: OutboxChannel<T>,
        itemId: String,
        edit: T,
        onDevice: suspend () -> Unit,
    ): String? {
        require(channels[channel.name] === channel) { "'${channel.name}' is not one of this outbox's channels" }
        require(EditKind.DELETE in channel.kinds) { "'${channel.name}' does not take ${EditKind.DELETE} edits" }
        val item = ItemRef(channel.name, itemId)
        val payload = json.encodeToString(channel.serializer, edit)
        val id =
            store.inTransaction {
                onDevice()
                val deletion =
                    QueuedEdit(
                        id = newId(),
                        owner = person,
                        item = item,
                        kind = EditKind.DELETE,
                        payload = payload,
                        queuedAt = now(),
                    )
                deletion.id.takeIf { queueDeletion(deletion) }
            }
        editedSinceLastWave.update { it + item }
        newWork.tick()
        newRepairs.tick()
        return id
    }

    /** Queues [deletion] in place of what it makes pointless, unless the server need not hear of it. */
    private suspend fun queueDeletion(deletion: QueuedEdit): Boolean {
        val queued = store.editsOf(deletion.owner, deletion.item)
        // An earlier delete that is still to be sent does its work first. What came after it is about a new item.
        val current = queued.takeLastWhile { it.kind != EditKind.DELETE || it.state == EditState.GIVEN_UP }
        val creations = current.filter { it.kind == EditKind.CREATE }
        for (gone in unsent(deletion.owner).dependingOn(creations.map { it.id }.toSet()) - current) {
            store.delete(gone.id)
            owe(gone)
        }
        // One that may arrive yet stays, ahead of the delete: arriving after it, it would bring the item back.
        val stillComing =
            current.filter { it.canMakeItsItem() && it.mayHaveLanded() && it.state != EditState.GIVEN_UP }
        for (gone in current - stillComing) store.delete(gone.id)

        val isDeletedAlready = current.isEmpty() && queued.isNotEmpty()
        // Only sure if it was made here and nothing about it ever left. An earlier delete means the server had it.
        val wasNeverThere = creations.isNotEmpty() && current.none { it.mayHaveLanded() || it.kind == EditKind.DELETE }
        if (isDeletedAlready || wasNeverThere) return false
        val justAfter = queued.lastOrNull()?.let { it.queuedAt + 1.milliseconds }
        store.add(
            deletion.copy(
                queuedAt = laterOf(deletion.queuedAt, justAfter),
                waitsFor = stillComing.map { it.id },
            ),
        )
        return true
    }

    /**
     * Takes back an edit the server has never had: runs [onDevice], which undoes the change in the app's own tables, and
     * removes the edit in the same transaction, together with every edit that waits for it. In any other case nothing is
     * touched and [onDevice] doesn't run.
     *
     * Taking back a delete doesn't bring back the unsent edits it removed.
     */
    suspend fun takeBack(
        editId: String,
        onDevice: suspend () -> Unit,
    ): TakeBack {
        val result =
            store.inTransaction {
                val edit = store.find(editId)
                when {
                    edit == null -> {
                        TakeBack.NOT_QUEUED
                    }

                    edit.mayHaveLanded() -> {
                        TakeBack.MAY_HAVE_LANDED
                    }

                    else -> {
                        onDevice()
                        remove(edit)
                        TakeBack.TAKEN_BACK
                    }
                }
            }
        if (result == TakeBack.TAKEN_BACK) {
            newRepairs.tick()
            newWork.tick()
        }
        return result
    }

    /** Removes [edit] and every edit that waits for it, and owes their items a repair. */
    private suspend fun remove(edit: QueuedEdit) {
        for (gone in unsent(edit.owner).dependingOn(setOf(edit.id)) + edit) {
            store.delete(gone.id)
            owe(gone)
        }
    }

    /**
     * The items [person] has edited and the server has not judged yet, set-aside edits included. The server's version of
     * such an item must not replace what the device shows. That holds while nobody is signed in too.
     */
    suspend fun unsentItems(person: String): Set<ItemRef> =
        store
            .inTransaction { unsent(person) + store.edits(person, EditState.SENDING) }
            .map { it.item }
            .toSet()

    /**
     * The items [person] may have made that the server did not take. Each is perhaps nowhere but on this device, so it
     * must not go because the server doesn't have it.
     */
    suspend fun givenUpNewItems(person: String): Set<ItemRef> =
        store
            .edits(person, EditState.GIVEN_UP)
            .filter { it.canMakeItsItem() }
            .map { it.item }
            .toSet()

    /** The edits still to be sent, the one on its way included, oldest first. */
    fun waiting(): Flow<List<QueuedEdit>> = watch(EditState.WAITING, EditState.SENDING)

    /** The edits given up, oldest first. */
    fun givenUp(): Flow<List<QueuedEdit>> = watch(EditState.GIVEN_UP)

    /** The edits set aside with a given-up one, oldest first. What happens to that one happens to them. */
    fun setAside(): Flow<List<QueuedEdit>> = watch(EditState.SET_ASIDE)

    @OptIn(ExperimentalCoroutinesApi::class)
    private fun watch(vararg states: EditState): Flow<List<QueuedEdit>> =
        owner.flatMapLatest { person -> if (person == null) flowOf([]) else store.watch(person, states.toSet()) }

    /** Sends a given-up edit again, with all its tries back, and then what was set aside with it. */
    suspend fun retry(editId: String) {
        store.inTransaction {
            val edit = store.find(editId)
            if (edit?.state == EditState.GIVEN_UP) {
                store.update(edit.copy(state = EditState.WAITING, failures = 0, lastError = null))
                sortDependents(edit.owner)
            }
        }
        newWork.tick()
    }

    /**
     * Lets an edit go for good, and with it every edit that waits for it. Their items are owed a repair, because the
     * device still shows the edits.
     */
    suspend fun dismiss(editId: String) {
        store.inTransaction {
            val edit = store.find(editId)
            if (edit != null) remove(edit)
        }
        newRepairs.tick()
        // Edits of the same item may have been waiting behind it.
        newWork.tick()
    }

    /**
     * The items [person] is owed a new reading of. Leave one alone while it is among [unsentItems], and call [settle] once
     * it has been read.
     */
    suspend fun repairs(person: String): List<Repair> = store.repairs(person)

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
            val interrupted = sortOutInterrupted(person)
            val justEdited = editedSinceLastWave.value
            val startedAt = now()
            val [later, now] =
                store.edits(person, EditState.WAITING).distinctBy { it.item }.partition {
                    !ignoringWaits && it.item !in justEdited && retries.waitLeft(it, startedAt) > Duration.ZERO
                }
            // Only now that the queue has been read: if that fails, the next wave still has to know.
            editedSinceLastWave.update { it - justEdited }
            val outcomes = now.mapNotNull { edit -> sendOne(person, edit.id)?.let { edit to it } }
            val failed = outcomes.filter { [_, outcome] -> outcome != Outcome.SENT }
            val sent = outcomes.filter { [_, outcome] -> outcome == Outcome.SENT }.map { [edit, _] -> edit.item }
            Wave(
                sent = sent,
                unanswered =
                    failed.count { [_, outcome] ->
                        outcome == Outcome.UNREACHED || outcome == Outcome.UNANSWERED
                    },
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
        val edit = store.inTransaction { claim(person, id) } ?: return null
        val isAheadOfItsWait = retries.waitLeft(edit, now()) > Duration.ZERO
        val failure = failureOf(edit)
        // The answer is here, so it is kept even if the wave is being cancelled.
        return withContext(NonCancellable) {
            if (failure == null) {
                store.inTransaction {
                    store.delete(id)
                    owe(edit)
                }
                newRepairs.tick()
                return@withContext Outcome.SENT
            }
            val outcome =
                store.inTransaction {
                    // Read once more: it may have been let go of or replaced while it was on its way.
                    store.find(id)?.let { current ->
                        record(current.copy(state = EditState.WAITING), failure, isAheadOfItsWait)
                    }
                }
            if (outcome == Outcome.GIVEN_UP) newRepairs.tick()
            // It is gone, which may have let the delete behind it go.
            if (outcome == null) newWork.tick()
            outcome
        }
    }

    /** The edit called [id] if it is still there to send. Asked as its turn comes: the wave may have been busy for a while. */
    private suspend fun claim(
        person: String,
        id: String,
    ): QueuedEdit? {
        val edit = store.find(id)?.takeIf { it.state == EditState.WAITING && owner.value == person } ?: return null
        // An older one goes first: the person has just sent it again, or it was set aside.
        if (store.editsOf(person, edit.item).first { it.isUnsent() }.id != id) return null
        // What it waits for is gone from the queue once the server has it.
        if (edit.waitsFor.any { store.find(it) != null }) return null
        // Noted before it leaves, or an app closed before the answer would not know it ever went.
        store.update(edit.copy(state = EditState.SENDING))
        return edit
    }

    /** Sends [edit] and returns what went wrong, or null when the server accepted it. */
    private suspend fun failureOf(edit: QueuedEdit): SyncFailure? =
        try {
            (sender.send(edit) as? SyncResult.Failure)?.failure
        } catch (e: TimeoutCancellationException) {
            // The sender's own timeout, unless it is the wave that ran out of time.
            currentCoroutineContext().ensureActive()
            Thrown(e.name(), FailureMeaning.NO_ANSWER)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Never a reason to lose the edit, or to hold up the others.
            Thrown(e.name(), FailureMeaning.SERVER_TROUBLE)
        }

    /**
     * Lets the edit an earlier wave was sending when it was stopped wait again, or gives it up if it must not be sent
     * twice. Returns how many were given up.
     */
    private suspend fun sortOutInterrupted(person: String): Int {
        val givenUp =
            store.inTransaction {
                store.edits(person, EditState.SENDING).count { edit ->
                    val noted = edit.copy(state = EditState.WAITING, lastError = INTERRUPTED, mayHaveLanded = true)
                    if (edit.isSafeToRepeat()) store.update(noted)
                    !edit.isSafeToRepeat() && giveUp(noted.copy(lastTriedAt = now())) == Outcome.GIVEN_UP
                }
            }
        if (givenUp > 0) newRepairs.tick()
        return givenUp
    }

    private fun QueuedEdit.isSafeToRepeat(): Boolean = channels[item.channel]?.isSafeToRepeat == true

    private suspend fun record(
        edit: QueuedEdit,
        failure: SyncFailure,
        isAheadOfItsWait: Boolean,
    ): Outcome? {
        val now = now()
        val noted =
            edit.copy(
                lastError = failure.code,
                mayHaveLanded = edit.mayHaveLanded || failure.meaning.mayHaveLanded,
            )
        if (failure.meaning.mayHaveLanded && !edit.isSafeToRepeat()) return giveUp(noted.copy(lastTriedAt = now))
        return when (failure.meaning) {
            FailureMeaning.NOT_DELIVERED -> {
                keep(noted, now)
                Outcome.UNREACHED
            }

            FailureMeaning.NO_ANSWER -> {
                keep(noted, now)
                Outcome.UNANSWERED
            }

            FailureMeaning.SERVER_TROUBLE -> {
                if (isAheadOfItsWait) keepWaiting(noted) else spendTry(noted, now)
            }

            FailureMeaning.REFUSED, FailureMeaning.UNREADABLE_ANSWER -> {
                giveUp(noted.copy(lastTriedAt = now))
            }
        }
    }

    private suspend fun keep(
        edit: QueuedEdit,
        now: Instant,
    ) {
        // An edit already waiting because of earlier trouble goes on with that wait.
        store.update(if (edit.failures == 0) edit.copy(lastTriedAt = now) else edit)
    }

    private suspend fun keepWaiting(edit: QueuedEdit): Outcome {
        store.update(edit)
        return Outcome.TROUBLED
    }

    private suspend fun spendTry(
        edit: QueuedEdit,
        now: Instant,
    ): Outcome? {
        val spent = edit.copy(failures = edit.failures + 1, lastTriedAt = now)
        if (retries.isUsedUp(spent.failures)) return giveUp(spent)
        store.update(spent)
        return Outcome.TROUBLED
    }

    /** Gives [edit] up, or returns null if nobody needs to know: the item has been deleted in the meantime. */
    private suspend fun giveUp(edit: QueuedEdit): Outcome? {
        val isDeleted = unsent(edit.owner).any { it.kind == EditKind.DELETE && edit.id in it.waitsFor }
        if (isDeleted) {
            store.delete(edit.id)
            return null
        }
        store.update(edit.copy(state = EditState.GIVEN_UP))
        owe(edit)
        if (edit.kind == EditKind.CREATE) sortDependents(edit.owner)
        return Outcome.GIVEN_UP
    }

    /** The queued edits by which [person] creates [item]. */
    private suspend fun creationsOf(
        person: String,
        item: ItemRef,
    ): List<QueuedEdit> = store.editsOf(person, item).filter { it.kind == EditKind.CREATE }

    /** What [person] has made and still wants sent, set aside or not. */
    private suspend fun unsent(person: String): List<QueuedEdit> =
        store.edits(person, EditState.WAITING) + store.edits(person, EditState.SET_ASIDE)

    /** Sets aside what waits for a given-up edit, and lets the rest wait again. */
    private suspend fun sortDependents(person: String) {
        val unsent = unsent(person)
        val givenUp = store.edits(person, EditState.GIVEN_UP).map { it.id }.toSet()
        val stuck = unsent.dependingOn(givenUp).map { it.id }.toSet()
        for (edit in unsent) {
            val state = if (edit.id in stuck) EditState.SET_ASIDE else EditState.WAITING
            if (state != edit.state) store.update(edit.copy(state = state))
        }
    }

    /** The time in whole milliseconds, which is what a database keeps. */
    private fun now(): Instant = Instant.fromEpochMilliseconds(clock.now().toEpochMilliseconds())

    private suspend fun owe(edit: QueuedEdit) = store.saveRepair(Repair(edit.owner, edit.item, newId()))

    /**
     * Forgets the changes and deletes that were given up long ago. The server's version of those items is back on the
     * device. One that would have made its item is kept, because the item may be nowhere else. So nothing that waits for
     * a forgotten edit is left behind: edits only wait for those that make an item.
     */
    private suspend fun forgetExpired(person: String) {
        val cutoff = now() - KEEPS_GIVEN_UP_FOR
        store.inTransaction {
            store
                .edits(person, EditState.GIVEN_UP)
                .filter { !it.canMakeItsItem() && (it.lastTriedAt ?: it.queuedAt) < cutoff }
                .forEach { store.delete(it.id) }
        }
    }

    /** How long until the first of [edits] is worth another try, leaving out those only a connection would help. */
    private suspend fun retryIn(edits: List<Pair<QueuedEdit, Outcome>>): Duration? {
        val now = now()
        return edits
            .mapNotNull { [edit, outcome] -> store.find(edit.id)?.let { it to outcome } }
            .filter { [edit, outcome] ->
                edit.state == EditState.WAITING && (edit.failures > 0 || outcome == Outcome.UNANSWERED)
            }.minOfOrNull { [edit, outcome] ->
                val wait = retries.waitLeft(edit, now)
                if (outcome != Outcome.TROUBLED && wait == Duration.ZERO) RetrySchedule.AFTER_NO_ANSWER else wait
            }
    }

    private enum class Outcome { SENT, UNREACHED, UNANSWERED, TROUBLED, GIVEN_UP }

    private class Thrown(
        override val code: String,
        override val meaning: FailureMeaning,
    ) : SyncFailure

    private companion object {
        val KEEPS_GIVEN_UP_FOR = 30.days

        /** The code of an edit whose sending was cut short. */
        const val INTERRUPTED = "SEND_INTERRUPTED"
    }
}

/** Whether the server has the item once it accepts this, even if it didn't before. */
private fun QueuedEdit.canMakeItsItem(): Boolean = kind == EditKind.CREATE || kind == EditKind.UPSERT

/** Whether the server may have it. One on its way counts, since nobody knows yet. */
private fun QueuedEdit.mayHaveLanded(): Boolean = mayHaveLanded || state == EditState.SENDING

/** Whether it is still to be sent, now or once what it waits for is there. */
private fun QueuedEdit.isUnsent(): Boolean = state == EditState.WAITING || state == EditState.SET_ASIDE

/** Whether it can't be sent as things stand. */
private fun QueuedEdit.isStuck(): Boolean = state == EditState.GIVEN_UP || state == EditState.SET_ASIDE

/** Those of these edits that wait for one of [ids], directly or through another. */
private fun List<QueuedEdit>.dependingOn(ids: Set<String>): List<QueuedEdit> {
    var found = emptySet<String>()
    while (true) {
        val more = filter { edit -> edit.waitsFor.any { it in ids || it in found } }
        if (more.size == found.size) return more
        found = more.map { it.id }.toSet()
    }
}

private fun Exception.name(): String = this::class.simpleName ?: "Exception"

private fun MutableStateFlow<Long>.tick() = update { it + 1 }

private fun laterOf(
    one: Instant,
    other: Instant?,
): Instant = if (other == null) one else maxOf(one, other)
