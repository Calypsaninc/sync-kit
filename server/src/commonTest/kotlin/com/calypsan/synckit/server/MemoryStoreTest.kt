package com.calypsan.synckit.server

import com.calypsan.synckit.server.testing.TableToTest
import com.calypsan.synckit.server.testing.serverStoreTests
import com.calypsan.synckit.server.testing.sourceTableTests
import io.kotest.core.spec.style.FunSpec

/** The store in memory must be like a real one, or the other tests here would prove little. */
class MemoryStoreTest :
    FunSpec({
        serverStoreTests { MemoryStore([]) }

        sourceTableTests {
            val table = MemoryTable()
            TableToTest(
                store = MemoryStore([table]),
                table = table,
                newRow = { id -> Note(id, text = "some text") },
                changedRow = { id -> Note(id, text = "another text") },
            )
        }
    })
