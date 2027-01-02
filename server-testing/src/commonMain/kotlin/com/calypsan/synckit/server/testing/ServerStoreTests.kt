package com.calypsan.synckit.server.testing

import com.calypsan.synckit.server.ServerStore
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

private const val ANN = "ann"
private const val BEA = "bea"
private const val NOTES = "notes"

/**
 * What every [ServerStore] must do. Call it from a spec, with a function that opens a new, empty store:
 *
 * ```
 * class MyStoreTest : FunSpec({ serverStoreTests { MyStore(openEmptyDatabase()) } })
 * ```
 *
 * [sourceTableTests] checks that the store shares its transactions with the app's own tables.
 */
fun FunSpec.serverStoreTests(newStore: suspend () -> ServerStore) {
    test("the counter begins at one and never gives a number twice") {
        val store = newStore()
        store.write { List(2) { store.nextRevision() } } shouldBe [1L, 2L]
        store.write { store.nextRevision() } shouldBe 3
    }

    test("an edit is remembered for its owner alone") {
        val store = newStore()
        store.write { store.remember(ANN, "e1", at = 1) }
        store.read { store.isRemembered(ANN, "e1") } shouldBe true
        store.read { store.isRemembered(ANN, "e2") } shouldBe false
        store.read { store.isRemembered(BEA, "e1") } shouldBe false
    }

    test("edits accepted before a time are forgotten, and no others") {
        val store = newStore()
        store.write { for (at in 1L..3L) store.remember(ANN, "e$at", at) }
        store.write { store.forgetEdits(before = 2) }
        store.read { (1..3).map { store.isRemembered(ANN, "e$it") } } shouldBe [false, true, true]
    }

    test("how far deletes were forgotten is kept for each person and domain, as last saved") {
        val store = newStore()
        store.read { store.forgottenUpTo(ANN) } shouldBe emptyMap()
        store.write {
            store.saveForgottenUpTo(ANN, NOTES, 1)
            store.saveForgottenUpTo(ANN, "tags", 2)
            store.saveForgottenUpTo(BEA, NOTES, Long.MAX_VALUE)
            store.saveForgottenUpTo(ANN, NOTES, 3)
        }
        store.read { store.forgottenUpTo(ANN) } shouldBe mapOf(NOTES to 3L, "tags" to 2L)
        store.read { store.forgottenUpTo(BEA) } shouldBe mapOf(NOTES to Long.MAX_VALUE)
    }

    test("the history has no name at first, and then the last one it was given") {
        val store = newStore()
        store.read { store.history() } shouldBe null
        for (name in ["first", "it's the second"]) {
            store.write { store.saveHistory(name) }
            store.read { store.history() } shouldBe name
        }
    }

    test("a write that fails leaves everything as it was, and the next one works") {
        val store = newStore()
        store.write {
            val _ = store.nextRevision()
            store.remember(ANN, "before", at = 1)
            store.saveForgottenUpTo(ANN, NOTES, 1)
            store.saveHistory("first")
        }
        val trouble = IllegalStateException("in the middle")
        shouldThrow<IllegalStateException> {
            store.write {
                val _ = store.nextRevision()
                store.forgetEdits(before = 2)
                store.remember(ANN, "during", at = 2)
                store.saveForgottenUpTo(ANN, NOTES, 2)
                store.saveHistory("second")
                throw trouble
            }
        } shouldBe trouble
        store.read { ["before", "during"].map { store.isRemembered(ANN, it) } } shouldBe [true, false]
        store.read { store.forgottenUpTo(ANN) } shouldBe mapOf(NOTES to 1L)
        store.read { store.history() } shouldBe "first"
        store.write { store.nextRevision() } shouldBe 2
    }
}
