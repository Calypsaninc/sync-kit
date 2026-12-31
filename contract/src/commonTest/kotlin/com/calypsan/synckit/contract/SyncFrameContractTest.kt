package com.calypsan.synckit.contract

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

class SyncFrameContractTest :
    FunSpec({
        test("SyncFrame round-trips domain, revision, and body") {
            val frame = SyncFrame(domain = "notes", revision = 42L, json = """{"id":"n1"}""")
            val decoded = wireJson.decodeFromString<SyncFrame>(wireJson.encodeToString(frame))
            decoded shouldBe frame
        }

        test("control frame carries a null revision") {
            val frame = SyncFrame(domain = SyncFrame.CONTROL, json = """{"type":"Heartbeat"}""")
            val decoded = wireJson.decodeFromString<SyncFrame>(wireJson.encodeToString(frame))
            decoded.revision shouldBe null
            decoded.domain shouldBe SyncFrame.CONTROL
        }
    })
