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

        test("Changes keeps its field names") {
            val changes = Changes(setOf("notes"), history = "h1", forgottenUpTo = mapOf("tags" to 7L))
            val json = """{"domains":["notes"],"history":"h1","forgottenUpTo":{"tags":7}}"""
            wireJson.encodeToString(changes) shouldBe json
            wireJson.decodeFromString<Changes>(json) shouldBe changes
        }

        test("Changes with only domains is read as from a server that has nothing else to say") {
            wireJson.decodeFromString<Changes>("""{"domains":["notes"]}""") shouldBe
                Changes(setOf("notes"), history = null, forgottenUpTo = emptyMap())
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
