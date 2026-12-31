package com.calypsan.synckit.outbox.testing

import com.calypsan.synckit.outbox.EditKind
import com.calypsan.synckit.outbox.EditState
import com.calypsan.synckit.outbox.ItemRef
import com.calypsan.synckit.outbox.QueuedEdit
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlin.time.Instant

class InMemoryOutboxStoreTest :
    FunSpec({
        outboxStoreTests { InMemoryOutboxStore() }

        test("edits added side by side in one transaction are all kept") {
            val store = InMemoryOutboxStore()
            val count = 1_000
            withContext(Dispatchers.Default) {
                store.inTransaction {
                    coroutineScope {
                        repeat(count) { n ->
                            launch {
                                store.add(
                                    QueuedEdit(
                                        id = "e$n",
                                        owner = "ann",
                                        item = ItemRef("notes", "n$n"),
                                        kind = EditKind.UPDATE,
                                        payload = "{}",
                                        queuedAt = Instant.fromEpochMilliseconds(0),
                                    ),
                                )
                            }
                        }
                    }
                }
            }
            store.edits("ann", EditState.WAITING).size shouldBe count
        }
    })
