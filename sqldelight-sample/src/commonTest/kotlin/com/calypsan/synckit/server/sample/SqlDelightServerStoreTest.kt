package com.calypsan.synckit.server.sample

import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.server.testing.TableToTest
import com.calypsan.synckit.server.testing.serverStoreTests
import com.calypsan.synckit.server.testing.sourceTableTests
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.drop
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch

private const val MANY = 200

class SqlDelightServerStoreTest :
    FunSpec({
        val opened = mutableListOf<SampleServer>()

        suspend fun open(): SampleServer = SampleServer.open().also { server -> opened += server }

        afterTest {
            for (server in opened) server.close()
            opened.clear()
        }

        serverStoreTests { open().store }

        sourceTableTests {
            val server = open()
            TableToTest(
                store = server.store,
                table = server.notes.table,
                newRow = { id -> NoteRow(id, "some text") },
                changedRow = { id -> NoteRow(id, "another text") },
            )
        }

        test("what was saved is there after the server was stopped and started again") {
            val server = open()
            server.store.write {
                val _ = server.store.nextRevision()
                server.store.saveHistory("first")
            }
            val again = server.restarted()
            opened[opened.lastIndex] = again
            again.store.read { again.store.history() } shouldBe "first"
            again.store.write { again.store.nextRevision() } shouldBe 2
        }

        test("the app's own transaction takes part in the store's") {
            val server = open()
            shouldThrow<IllegalStateException> {
                server.store.write {
                    server.database.transaction { server.notes.table.save("ann", NoteRow("a", "A", revision = 1)) }
                    error("afterwards")
                }
            }
            server.store.read { server.notes.table.read("ann", ["a"]) } shouldBe []
        }

        test("an edit is not accepted if a transaction of the app's own failed inside it, even if the app went on") {
            val server = open()
            shouldThrow<IllegalStateException> {
                server.edits.change("ann", "e1", server.notes, "n") {
                    val _ = runCatching { server.database.transaction { error("the app's own trouble") } }
                    SyncResult.Success(NoteRow("n", "A"))
                }
            }
            server.store.read { server.store.isRemembered("ann", "e1") } shouldBe false
            server.store.read { server.notes.table.read("ann", ["n"]) } shouldBe []
        }

        test("an edit is not accepted if the app rolled back inside it") {
            val server = open()
            shouldThrow<IllegalStateException> {
                server.edits.change("ann", "e1", server.notes, "n") {
                    server.database.transaction { rollback() }
                    SyncResult.Success(NoteRow("n", "A"))
                }
            }
            server.store.read { server.store.isRemembered("ann", "e1") } shouldBe false
        }

        test("many edits at once, from several threads, are numbered without a gap and go out in order") {
            val server = open()
            coroutineScope {
                val connected = Job()
                val heard =
                    async(io) {
                        server.live
                            .listen("ann")
                            .onEach { val _ = connected.complete() }
                            .drop(1)
                            .take(MANY)
                            .toList()
                    }
                connected.join()
                repeat(MANY) { i ->
                    launch(io) {
                        server.edits.change("ann", "e$i", server.notes, "n$i") { SyncResult.Success(NoteRow("n$i", "$i")) } shouldBe
                            SyncResult.Success(Unit)
                    }
                }
                heard.await().map { it.revision } shouldBe (1L..MANY).toList()
            }
        }

        test("the app can write on its own at the same time, and nobody is turned away") {
            val server = open()
            coroutineScope {
                launch(io) {
                    repeat(MANY) { i ->
                        server.database.transaction {
                            server.notes.table.save("bea", NoteRow("own $i", "text", revision = 1))
                        }
                    }
                }
                repeat(MANY) { i ->
                    launch(io) {
                        server.edits.change("ann", "e$i", server.notes, "n$i") { SyncResult.Success(NoteRow("n$i", "$i")) } shouldBe
                            SyncResult.Success(Unit)
                    }
                }
            }
            for (owner in ["ann", "bea"]) {
                server.store.read {
                    server.notes.table
                        .above(owner, since = 0, limit = Int.MAX_VALUE)
                        .size
                } shouldBe MANY
            }
        }

        test("the tables keep their form") {
            // A change here breaks every server's database until it migrates. Never make one without saying so in the release.
            open().schema() shouldBe
                [
                    "CREATE INDEX sync_accepted_edit_by_time ON sync_accepted_edit (accepted_at)",
                    "CREATE TABLE sync_accepted_edit (owner TEXT NOT NULL, edit_id TEXT NOT NULL, " +
                        "accepted_at INTEGER NOT NULL, PRIMARY KEY (owner, edit_id)) WITHOUT ROWID",
                    "CREATE TABLE sync_forgotten (owner TEXT NOT NULL, domain TEXT NOT NULL, " +
                        "revision INTEGER NOT NULL, PRIMARY KEY (owner, domain)) WITHOUT ROWID",
                    "CREATE TABLE sync_state (id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1), " +
                        "revision INTEGER NOT NULL, history TEXT)",
                ]
        }
    })
