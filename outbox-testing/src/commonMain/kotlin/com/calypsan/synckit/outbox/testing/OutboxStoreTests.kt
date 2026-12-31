package com.calypsan.synckit.outbox.testing

import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.OutboxStore
import com.calypsan.synckit.outbox.QueuedEdit
import com.calypsan.synckit.outbox.Repair
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.flow.first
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

/** The error the tests throw to end a transaction. */
private class Stop : Exception("stop")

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

    test("watching gives what is there, and then each change") {
        val store = newStore()
        val watched = store.watch("ann", EditState.WAITING)
        watched.first() shouldBe []
        store.add(edit("hers", owner = "bea"))
        store.add(edit("e1"))
        watched.first { it.isNotEmpty() }.map { it.id } shouldBe ["e1"]
        store.update(edit("e1", state = EditState.GIVEN_UP))
        watched.first { it.isEmpty() } shouldBe []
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
                throw Stop()
            }
        }
        store.edits("ann", EditState.WAITING).map { it.id } shouldBe [BEFORE]
        store.repairs("ann") shouldBe []
    }

    test("a transaction inside another belongs to it: both are kept, or neither") {
        val inner = edit("inner")
        val store = newStore()
        shouldThrow<Stop> {
            store.inTransaction {
                store.inTransaction { store.add(inner) }
                store.find(inner.id) shouldBe inner
                throw Stop()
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
