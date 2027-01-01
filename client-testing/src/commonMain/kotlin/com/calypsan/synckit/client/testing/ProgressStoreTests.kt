package com.calypsan.synckit.client.testing

import com.calypsan.synckit.client.PassedOver
import com.calypsan.synckit.client.ProgressStore
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch

private const val ANN = "ann"
private const val NOTES = "notes"
private const val BEFORE = "before"

/** A cursor like any other, and the one after it. */
private const val CURSOR = 7L
private const val NEXT_CURSOR = CURSOR + 1

private fun passedOver(
    itemId: String?,
    owner: String = ANN,
    domain: String = NOTES,
    appVersion: String = "1.0",
) = PassedOver(
    owner = owner,
    domain = domain,
    itemId = itemId,
    appVersion = appVersion,
    error = "SerializationException",
)

/** The error the tests throw to end a transaction. */
private class Stop : Exception("stop")

private fun stop(): Nothing = throw Stop()

/**
 * What every [ProgressStore] must do. Call it from a spec, with a function that opens a new, empty store:
 *
 * ```
 * class MyStoreTest : FunSpec({ progressStoreTests { MyStore(openEmptyDatabase()) } })
 * ```
 *
 * It can't check that the store shares a transaction with the app's own tables. Test that beside it.
 */
fun FunSpec.progressStoreTests(newStore: suspend () -> ProgressStore) {
    cursorTests(newStore)
    passedOverTests(newStore)
    transactionTests(newStore)
}

private fun FunSpec.cursorTests(newStore: suspend () -> ProgressStore) {
    test("a cursor starts at zero, and is the last one saved, lower or higher") {
        val store = newStore()
        store.cursor(ANN, NOTES) shouldBe 0
        for (cursor in [CURSOR, Long.MAX_VALUE, 1L]) {
            store.saveCursor(ANN, NOTES, cursor)
            store.cursor(ANN, NOTES) shouldBe cursor
        }
    }

    test("each person has a cursor of their own in each domain") {
        val store = newStore()
        store.saveCursor(ANN, NOTES, 1)
        store.saveCursor(ANN, "tags", 2)
        store.saveCursor("bea", NOTES, CURSOR)
        store.cursor(ANN, NOTES) shouldBe 1
        store.cursor(ANN, "tags") shouldBe 2
        store.cursor("bea", NOTES) shouldBe CURSOR
        store.cursor("bea", "tags") shouldBe 0
    }
}

private fun FunSpec.passedOverTests(newStore: suspend () -> ProgressStore) {
    test("what was passed over is found by person and domain, exactly as stored") {
        val store = newStore()
        store.savePassedOver(passedOver("n1"))
        store.savePassedOver(passedOver(itemId = null))
        store.savePassedOver(passedOver("n1", owner = "bea"))
        store.savePassedOver(passedOver("n1", domain = "tags"))
        store.passedOver(ANN, NOTES) shouldContainExactlyInAnyOrder [passedOver("n1"), passedOver(itemId = null)]
        store.passedOver("bea", "tags") shouldBe []
    }

    test("an item is there once, as last passed over, and so is the one without an id") {
        val store = newStore()
        for (itemId in ["n1", null]) {
            store.savePassedOver(passedOver(itemId, appVersion = "1.0"))
            store.savePassedOver(passedOver(itemId, appVersion = "2.0"))
        }
        store.passedOver(ANN, NOTES) shouldContainExactlyInAnyOrder
            [passedOver("n1", appVersion = "2.0"), passedOver(itemId = null, appVersion = "2.0")]
    }

    test("forgetting one leaves the others, an empty id and no id included") {
        val store = newStore()
        val ids = ["n1", "", null]
        val mine = ids.map { passedOver(it) }
        val hers = ids.map { passedOver(it, owner = "bea") }
        val tags = ids.map { passedOver(it, domain = "tags") }
        for (forgotten in mine) {
            for (row in mine + hers + tags) store.savePassedOver(row)
            store.deletePassedOver(ANN, NOTES, forgotten.itemId)
            store.passedOver(ANN, NOTES) shouldContainExactlyInAnyOrder mine - forgotten
            store.passedOver("bea", NOTES) shouldContainExactlyInAnyOrder hers
            store.passedOver(ANN, "tags") shouldContainExactlyInAnyOrder tags
        }
    }
}

private fun FunSpec.transactionTests(newStore: suspend () -> ProgressStore) {
    test("a transaction that throws leaves nothing behind") {
        val store = newStore()
        store.savePassedOver(passedOver(BEFORE))
        shouldThrow<Stop> {
            store.inTransaction {
                store.saveCursor(ANN, NOTES, CURSOR)
                store.savePassedOver(passedOver("during"))
                store.deletePassedOver(ANN, NOTES, BEFORE)
                stop()
            }
        }
        store.cursor(ANN, NOTES) shouldBe 0
        store.passedOver(ANN, NOTES) shouldBe [passedOver(BEFORE)]
    }

    test("a transaction that is cancelled leaves nothing behind, and the store still works") {
        val store = newStore()
        coroutineScope {
            val hasWritten = CompletableDeferred<Unit>()
            val writer =
                launch {
                    store.inTransaction {
                        store.saveCursor(ANN, NOTES, CURSOR)
                        hasWritten.complete(Unit)
                        awaitCancellation()
                    }
                }
            hasWritten.await()
            writer.cancelAndJoin()
        }
        store.cursor(ANN, NOTES) shouldBe 0
        store.saveCursor(ANN, NOTES, NEXT_CURSOR)
        store.cursor(ANN, NOTES) shouldBe NEXT_CURSOR
    }

    test("a transaction that fails inside another undoes its own writes only") {
        val store = newStore()
        store.inTransaction {
            store.saveCursor(ANN, NOTES, 1)
            shouldThrow<Stop> {
                store.inTransaction {
                    store.saveCursor(ANN, NOTES, 2)
                    stop()
                }
            }
            store.savePassedOver(passedOver("then"))
        }
        store.cursor(ANN, NOTES) shouldBe 1
        store.passedOver(ANN, NOTES) shouldBe [passedOver("then")]
    }

    test("a transaction inside another belongs to it: both are kept, or neither") {
        val store = newStore()
        shouldThrow<Stop> {
            store.inTransaction {
                store.inTransaction { store.saveCursor(ANN, NOTES, CURSOR) }
                store.cursor(ANN, NOTES) shouldBe CURSOR
                stop()
            }
        }
        store.cursor(ANN, NOTES) shouldBe 0
    }
}
