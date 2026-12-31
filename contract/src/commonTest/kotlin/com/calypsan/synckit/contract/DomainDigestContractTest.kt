package com.calypsan.synckit.contract

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

class DomainDigestContractTest :
    FunSpec({

        test("DomainDigest round-trips") {
            val original = DomainDigest(cursor = 42, count = 7, hash = "sha256:abc123")
            val json = wireJson.encodeToString(DomainDigest.serializer(), original)
            val decoded = wireJson.decodeFromString(DomainDigest.serializer(), json)
            decoded shouldBe original
        }
    })
