package com.calypsan.synckit.server.testing

import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.server.ServerStore
import com.calypsan.synckit.server.SourceTable
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe

private const val ANN = "ann"
private const val BEA = "bea"

/** An app's [table] for [sourceTableTests], empty, with the [store] of the same database. */
class TableToTest<T : SyncPayload>(
    val store: ServerStore,
    val table: SourceTable<T>,
    /** Makes a row with this id, and with everything in it that is the app's own. */
    val newRow: (id: String) -> T,
    /** Makes a row with this id in which everything that is the app's own differs from [newRow]. */
    val changedRow: (id: String) -> T,
) {
    /** Saves a row under this [revision], for Ann if nobody else is named. */
    internal suspend fun save(
        id: String,
        revision: Long,
        owner: String = ANN,
        deletedAt: Long? = null,
    ): T {
        val row = table.stamped(newRow(id), revision, deletedAt)
        store.write { table.save(owner, row) }
        return row
    }

    internal suspend fun read(
        owner: String,
        vararg ids: String,
    ): List<T> = store.read { table.read(owner, ids.toList()) }
}

/**
 * What every [SourceTable] must do. Run it on each of the app's tables, because a mistake in one of its queries breaks
 * sync without a sound. Call it from a spec, with a function that opens the table in a new, empty database:
 *
 * ```
 * class NoteTableTest :
 *     FunSpec({
 *         sourceTableTests {
 *             TableToTest(
 *                 store = store,
 *                 table = NoteTable(queries),
 *                 newRow = { id -> NoteRow(id, "some text") },
 *                 changedRow = { id -> NoteRow(id, "another text") },
 *             )
 *         }
 *     })
 * ```
 */
fun <T : SyncPayload> FunSpec.sourceTableTests(open: suspend () -> TableToTest<T>) {
    readingTests(open)
    savingTests(open)
    forgettingTests(open)
}

private fun <T : SyncPayload> FunSpec.readingTests(open: suspend () -> TableToTest<T>) {
    test("what is above a revision comes lowest first, deleted ones included, and no more than asked for") {
        val on = open()
        val third = on.save("a", 3)
        val first = on.save("b", 1)
        val second = on.save("c", 2, deletedAt = 1)
        on.store.read { on.table.above(ANN, since = 0, limit = 9) } shouldBe [first, second, third]
        on.store.read { on.table.above(ANN, since = 0, limit = 2) } shouldBe [first, second]
        on.store.read { on.table.above(ANN, since = 1, limit = 1) } shouldBe [second]
        on.store.read { on.table.above(ANN, since = 3, limit = 9) } shouldBe []
    }

    test("rows are read by their ids, deleted ones included") {
        val on = open()
        val here = on.save("it's here", 1)
        val deleted = on.save("deleted", 2, deletedAt = 1)
        val _ = on.save("not asked for", 3)
        on.read(ANN, "it's here", "deleted", "never there") shouldContainExactlyInAnyOrder [here, deleted]
        on.read(ANN) shouldBe []
    }

    test("the revisions are those of rows that are there, up to the one given") {
        val on = open()
        val _ = on.save("a", 1)
        val _ = on.save("deleted", 2, deletedAt = 1)
        val _ = on.save("b", 3)
        val _ = on.save("later", 4)
        on.store.read { on.table.revisions(ANN, upTo = 3) } shouldBe mapOf("a" to 1L, "b" to 3L)
    }

    test("nobody is given a row of somebody else") {
        val on = open()
        val _ = on.save("a", 1, owner = BEA)
        on.store.read { on.table.above(ANN, since = 0, limit = 9) } shouldBe []
        on.read(ANN, "a") shouldBe []
        on.store.read { on.table.revisions(ANN, upTo = 9) } shouldBe emptyMap()
    }
}

private fun <T : SyncPayload> FunSpec.savingTests(open: suspend () -> TableToTest<T>) {
    test("a row comes back as it was saved, also in place of an earlier one") {
        val on = open()
        val first = on.save("a", 1)
        on.read(ANN, "a") shouldBe [first]
        val deleted = on.save("a", 2, deletedAt = Long.MAX_VALUE)
        on.read(ANN, "a") shouldBe [deleted]
        val last = on.save("a", Long.MAX_VALUE)
        on.read(ANN, "a") shouldBe [last]
    }

    test("a changed row replaces the one that is there, with everything in it") {
        val on = open()
        val first = on.save("a", 1)
        val changed = on.table.stamped(on.changedRow("a"), revision = 2, deletedAt = null)
        changed shouldNotBe on.table.stamped(first, revision = 2, deletedAt = null)
        on.store.write { on.table.save(ANN, changed) }
        on.read(ANN, "a") shouldBe [changed]
    }

    test("two people can each have a row with the same id") {
        val on = open()
        val hers = on.save("a", 1, owner = BEA)
        val mine = on.save("a", 2)
        on.read(BEA, "a") shouldBe [hers]
        on.read(ANN, "a") shouldBe [mine]
    }

    test("a stamp changes the revision and when it was deleted, and nothing else while it is there") {
        val on = open()
        val row = on.newRow("a")
        val stamped = on.table.stamped(row, revision = 2, deletedAt = null)
        stamped.id shouldBe "a"
        stamped.revision shouldBe 2
        stamped.deletedAt shouldBe null
        on.table.stamped(stamped, row.revision, row.deletedAt) shouldBe row
        val deleted = on.table.stamped(row, revision = 3, deletedAt = 1)
        deleted.id shouldBe "a"
        deleted.revision shouldBe 3
        deleted.deletedAt shouldBe 1
    }

    test("a row and what the store remembers are saved together, or not at all") {
        val on = open()
        val before = on.save("a", 1)
        val trouble = IllegalStateException("in the middle")
        shouldThrow<IllegalStateException> {
            on.store.write {
                val revision = on.store.nextRevision()
                on.store.remember(ANN, "e1", at = 1)
                for (id in ["a", "b"]) {
                    on.table
                        .save(ANN, on.table.stamped(on.newRow(id), revision + 1, deletedAt = null))
                }
                throw trouble
            }
        } shouldBe trouble
        on.read(ANN, "a", "b") shouldBe [before]
        on.store.read { on.store.isRemembered(ANN, "e1") } shouldBe false
    }
}

private fun <T : SyncPayload> FunSpec.forgettingTests(open: suspend () -> TableToTest<T>) {
    test("rows deleted before a time are forgotten for everybody, and each owner's highest revision is told") {
        val on = open()
        val _ = on.save("old", 5, deletedAt = 1)
        val _ = on.save("older", 2, deletedAt = 1)
        val _ = on.save(id = "hers", revision = 3, owner = BEA, deletedAt = 9)
        val recent = on.save("recent", 6, deletedAt = 10)
        val here = on.save("here", 7)
        on.store.write { on.table.forgetDeleted(before = 10) } shouldBe mapOf(ANN to 5L, BEA to 3L)
        on.read(ANN, "old", "older", "recent", "here") shouldContainExactlyInAnyOrder [recent, here]
        on.read(BEA, "hers") shouldBe []
        on.store.write { on.table.forgetDeleted(before = 10) } shouldBe emptyMap()
    }
}
