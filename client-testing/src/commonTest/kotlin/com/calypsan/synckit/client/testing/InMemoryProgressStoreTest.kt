package com.calypsan.synckit.client.testing

import io.kotest.core.spec.style.FunSpec

class InMemoryProgressStoreTest :
    FunSpec({
        progressStoreTests { InMemoryProgressStore() }
    })
