package com.calypsan.synckit.outbox.testing

import io.kotest.core.spec.style.FunSpec

class InMemoryOutboxStoreTest :
    FunSpec({
        outboxStoreTests { InMemoryOutboxStore() }
    })
