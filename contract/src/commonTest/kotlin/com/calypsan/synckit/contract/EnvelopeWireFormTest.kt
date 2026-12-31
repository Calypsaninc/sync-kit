package com.calypsan.synckit.contract

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.builtins.serializer

/** Pins the exact JSON of the envelopes. A failure here means apps already in use could no longer read each other. */
class EnvelopeWireFormTest :
    FunSpec({
        test("SyncPage keeps its field names, with each row as encoded text") {
            val page = SyncPage(domain = "notes", items = ["""{"id":"n1"}"""], nextCursor = 7L, hasMore = true)
            val json = """{"domain":"notes","items":["{\"id\":\"n1\"}"],"nextCursor":7,"hasMore":true}"""
            wireJson.encodeToString(page) shouldBe json
            wireJson.decodeFromString<SyncPage>(json) shouldBe page
        }

        test("Mutated keeps its field names and carries its frames") {
            val mutated = Mutated(value = "ok", frames = [SyncFrame(domain = "notes", revision = 7L, json = "{}")])
            val json = """{"value":"ok","frames":[{"domain":"notes","revision":7,"json":"{}"}]}"""
            wireJson.encodeToString(Mutated.serializer(String.serializer()), mutated) shouldBe json
            wireJson.decodeFromString(Mutated.serializer(String.serializer()), json) shouldBe mutated
        }

        test("a Mutated without frames is read as having none") {
            wireJson.decodeFromString(Mutated.serializer(String.serializer()), """{"value":"ok"}""") shouldBe
                Mutated(value = "ok")
        }
    })
