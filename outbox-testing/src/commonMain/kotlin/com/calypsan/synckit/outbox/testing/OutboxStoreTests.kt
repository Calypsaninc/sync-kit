package com.calypsan.synckit.outbox.testing

import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.Repair
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

private val note = ItemRef("notes", "n1")
private val otherNote = ItemRef("notes", "n2")

private fun edit(
    id: String,
    at: Long = 0,
    owner: String = "ann",
    item: ItemRef = note,
    state: EditState = EditState.WAITING,
) = QueuedEdit(
    id = id,
    owner = owner,
    item = item,
    kind = EditKind.UPDATE,
    payload = "{}",
    queuedAt = Instant.fromEpochMilliseconds(at),
    state = state,
)

private const val GIVEN_UP_ID = "given up"
private const val BEFORE = "before"

/** How long a change may take to reach a watcher before the test gives up on it. */
private val PATIENCE = 10.seconds

/** The error the tests throw to end a transaction. */
private class Stop : Exception("stop")

private fun stop(): Nothing = throw Stop()

/**
 * What every [OutboxStore] must do. Call it from a spec, with a function that opens a new, empty store:
 *
 * ```
 * class MyStoreTest : FunSpec({ outboxStoreTests { MyStore(openEmptyDatabase()) } })
 * ```
 *
 * It can't check that the store shares a transaction with the app's own tables. Test that beside it.
 */
fun FunSpec.outboxStoreTests(newStore: suspend () -> OutboxStore) {
    editTests(newStore)
    transactionTests(newStore)
    repairTests(newStore)
}

private fun FunSpec.editTests(newStore: suspend () -> OutboxStore) {
    test("an edit comes back exactly as it was stored") {
        val full =
            QueuedEdit(
                id = "e1",
                owner = "ann",
                item = note,
                kind = EditKind.CREATE,
                payload = """{"text":"é \"quoted\""}""",
                queuedAt = Instant.fromEpochMilliseconds(1_234),
                state = EditState.GIVEN_UP,
                failures = 3,
                lastTriedAt = Instant.fromEpochMilliseconds(5_678),
                lastError = "SERVER_ERROR",
                mayHaveLanded = true,
                waitsFor = ["e0", "with \"quotes\", and commas"],
            )
        val store = newStore()
        store.add(full)
        store.add(edit("e2"))
        store.find("e1") shouldBe full
        store.find("e2") shouldBe edit("e2")
        store.find("none") shouldBe null
    }

    test("edits come oldest first, and those of the same moment by id") {
        val store = newStore()
        for (stored in [edit("c", at = 2), edit("b", at = 1), edit("a", at = 2)]) store.add(stored)
        store.edits("ann", EditState.WAITING).map { it.id } shouldBe ["b", "a", "c"]
        store.editsOf("ann", note).map { it.id } shouldBe ["b", "a", "c"]
    }

    test("edits are found by person and state, and an item's by person and item") {
        val store = newStore()
        store.add(edit("mine"))
        store.add(edit(GIVEN_UP_ID, state = EditState.GIVEN_UP))
        store.add(edit("other item", item = otherNote))
        store.add(edit("other channel", item = ItemRef("tags", "n1")))
        store.add(edit("hers", owner = "bea"))
        store.edits("ann", EditState.WAITING).map { it.id } shouldContainExactlyInAnyOrder
            ["mine", "other item", "other channel"]
        store.edits("ann", EditState.GIVEN_UP).map { it.id } shouldBe [GIVEN_UP_ID]
        store.editsOf("ann", note).map { it.id } shouldContainExactlyInAnyOrder ["mine", GIVEN_UP_ID]
    }

    test("an update replaces the edit, and never brings back one that is gone") {
        val store = newStore()
        store.add(edit("e1"))
        store.update(edit("e1").copy(failures = 1))
        store.find("e1")?.failures shouldBe 1
        store.delete("e1")
        store.update(edit("e1"))
        store.find("e1") shouldBe null
    }

    test("deleting an edit that isn't there does nothing") {
        val store = newStore()
        store.add(edit("e1"))
        store.delete("none")
        store.edits("ann", EditState.WAITING).size shouldBe 1
    }

    test("one watcher gets what is there, and then each change") {
        val store = newStore()
        coroutineScope {
            val seen = Channel<List<String>>(Channel.UNLIMITED)
            val watcher =
                launch {
                    store
                        .watch("ann", setOf(EditState.WAITING, EditState.SENDING))
                        .collect { edits -> seen.send(edits.map { "${it.id} ${it.state.wire}" }) }
                }

            // The very next thing it gives, apart from repeats, so nothing wrong may show up in between.
            suspend fun expect(
                next: List<String>,
                after: List<String>?,
            ) {
                withClue("Waiting to see $next") {
                    withTimeout(PATIENCE) { seen.receiveAsFlow().first { it != after } } shouldBe next
                }
            }
            expect([], after = null)
            store.add(edit("hers", owner = "bea"))
            store.add(edit("e1"))
            val e1Waits = "e1 waiting"
            expect([e1Waits], after = [])
            store.add(edit("e0"))
            expect(["e0 waiting", e1Waits], after = [e1Waits])
            // Still there while it changes from one to the other, and in the same place.
            store.update(edit("e0", state = EditState.SENDING))
            expect(["e0 sending", e1Waits], after = ["e0 waiting", e1Waits])
            store.delete("e0")
            expect([e1Waits], after = ["e0 sending", e1Waits])
            store.update(edit("e1", state = EditState.GIVEN_UP))
            expect([], after = [e1Waits])
            watcher.cancel()
        }
    }
}

private fun FunSpec.transactionTests(newStore: suspend () -> OutboxStore) {
    test("a transaction that throws leaves nothing behind") {
        val store = newStore()
        store.add(edit(BEFORE))
        shouldThrow<Stop> {
            store.inTransaction {
                store.add(edit("during"))
                store.delete(BEFORE)
                store.saveRepair(Repair("ann", note, "r1"))
                stop()
            }
        }
        store.edits("ann", EditState.WAITING).map { it.id } shouldBe [BEFORE]
        store.repairs("ann") shouldBe []
    }

    test("a transaction that is cancelled leaves nothing behind, and the store still works") {
        val store = newStore()
        coroutineScope {
            val hasWritten = CompletableDeferred<Unit>()
            val writer =
                launch {
                    store.inTransaction {
                        store.add(edit("during"))
                        hasWritten.complete(Unit)
                        awaitCancellation()
                    }
                }
            hasWritten.await()
            writer.cancelAndJoin()
        }
        store.add(edit("after"))
        store.edits("ann", EditState.WAITING).map { it.id } shouldBe ["after"]
    }

    test("a transaction that fails inside another undoes its own writes only") {
        val store = newStore()
        store.inTransaction {
            store.add(edit(BEFORE))
            shouldThrow<Stop> {
                store.inTransaction {
                    store.add(edit("during"))
                    store.delete(BEFORE)
                    stop()
                }
            }
            store.add(edit("then"))
        }
        store.edits("ann", EditState.WAITING).map { it.id } shouldBe [BEFORE, "then"]
    }

    test("a transaction inside another belongs to it: both are kept, or neither") {
        val inner = edit("inner")
        val store = newStore()
        shouldThrow<Stop> {
            store.inTransaction {
                store.inTransaction { store.add(inner) }
                store.find(inner.id) shouldBe inner
                stop()
            }
        }
        store.find(inner.id) shouldBe null
        store.inTransaction { store.inTransaction { store.add(inner) } }
        store.find(inner.id) shouldBe inner
    }
}

private fun FunSpec.repairTests(newStore: suspend () -> OutboxStore) {
    test("an item has one repair, the latest, and settling an older one leaves it") {
        val store = newStore()
        val [older, newer] = [Repair("ann", note, "r1"), Repair("ann", note, "r2")]
        store.saveRepair(older)
        store.saveRepair(newer)
        store.saveRepair(Repair("ann", otherNote, "r3"))
        store.deleteRepair(older)
        store.repairs("ann") shouldContainExactlyInAnyOrder [newer, Repair("ann", otherNote, "r3")]
        store.deleteRepair(newer)
        store.repairs("ann") shouldBe [Repair("ann", otherNote, "r3")]
    }

    test("two people's repairs of the same item are separate") {
        val store = newStore()
        store.saveRepair(Repair("ann", note, "r1"))
        store.saveRepair(Repair("bea", note, "r2"))
        store.repairs("ann") shouldBe [Repair("ann", note, "r1")]
        store.repairs("bea") shouldBe [Repair("bea", note, "r2")]
    }

    test("keeping one person removes everything of everybody else, and nothing of theirs") {
        val store = newStore()
        store.add(edit("mine"))
        store.add(edit(GIVEN_UP_ID, state = EditState.GIVEN_UP))
        store.add(edit("hers", owner = "bea"))
        store.saveRepair(Repair("ann", note, "r1"))
        store.saveRepair(Repair("bea", note, "r2"))
        store.deleteAllExcept("ann")
        store.find("hers") shouldBe null
        store.repairs("bea") shouldBe []
        store.editsOf("ann", note).size shouldBe 2
        store.repairs("ann").size shouldBe 1
    }
}
