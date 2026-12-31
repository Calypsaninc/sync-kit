package com.calypsan.synckit.contract

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

private val everyControl: List<Pair<SyncControl, String>> =
    [
        SyncControl.Heartbeat to """{"type":"SyncControl.Heartbeat"}""",
        SyncControl.CursorStale(lastKnownRevision = 9L) to
            """{"type":"SyncControl.CursorStale","lastKnownRevision":9}""",
        SyncControl.AccessChanged() to """{"type":"SyncControl.AccessChanged"}""",
        SyncControl.AccessChanged(AccessScope(mapOf("bookIds" to ["b1", "b2"], "collectionIds" to []))) to
            """{"type":"SyncControl.AccessChanged","scope":{"bookIds":["b1","b2"],"collectionIds":[]}}""",
        // The name ListenUp's servers and apps already use.
        SyncControl.DataChanged to """{"type":"SyncControl.LibraryDataChanged"}""",
        SyncControl.AppMessage("SyncControl.UserDeleted", buildJsonObject { put("reason", "removed") }) to
            """{"type":"SyncControl.UserDeleted","reason":"removed"}""",
    ]

/** Written out here, so a name dropped from the kit's own list is noticed. */
private val kitTypes: Set<String> =
    [
        "SyncControl.Heartbeat",
        "SyncControl.CursorStale",
        "SyncControl.AccessChanged",
        "SyncControl.LibraryDataChanged",
    ]

private fun read(json: String): SyncControl = wireJson.decodeFromString(json)

class SyncControlTest :
    FunSpec({
        everyControl.forEach { [control, json] ->
            test("$json is written and read as it always was") {
                wireJson.encodeToString(control) shouldBe json
                read(json) shouldBe control
            }
        }

        test("a control message this version doesn't know reaches the app whole") {
            read("""{"type":"Later.Thing","count":2}""") shouldBe
                SyncControl.AppMessage("Later.Thing", buildJsonObject { put("count", 2) })
        }

        test("a field added to a known message later is ignored") {
            read("""{"type":"SyncControl.CursorStale","lastKnownRevision":9,"why":"old"}""") shouldBe
                SyncControl.CursorStale(lastKnownRevision = 9L)
            read("""{"type":"SyncControl.Heartbeat","at":1}""") shouldBe SyncControl.Heartbeat
        }

        test("a known message is read by a Json with default settings too") {
            Json.decodeFromString<SyncControl>("""{"type":"SyncControl.CursorStale","lastKnownRevision":9}""") shouldBe
                SyncControl.CursorStale(lastKnownRevision = 9L)
        }

        test("an access change without a scope, or with a null one, means anything may have changed") {
            read("""{"type":"SyncControl.AccessChanged"}""") shouldBe SyncControl.AccessChanged(scope = null)
            read("""{"type":"SyncControl.AccessChanged","scope":null}""") shouldBe
                SyncControl.AccessChanged(scope = null)
        }

        test("a scope field that isn't a list of ids is skipped, and the ids beside it are kept") {
            read(
                """{"type":"SyncControl.AccessChanged","scope":{"bookIds":["b1"],"count":42,"numbers":[1],"in":{}}}""",
            ) shouldBe SyncControl.AccessChanged(AccessScope(mapOf("bookIds" to ["b1"])))
        }

        test("a message that isn't an object, or doesn't say what it is, is refused") {
            for (json in ["[]", "7", "{}", """{"type":7}""", """{"type":null}""", """{"type":{}}"""]) {
                shouldThrow<SerializationException> { read(json) }
            }
        }

        test("a stale cursor without its revision is refused") {
            shouldThrow<SerializationException> { read("""{"type":"SyncControl.CursorStale"}""") }
        }

        test("an app message can't take a name the kit uses, nor carry a second type") {
            SyncControl.KIT_TYPES shouldBe kitTypes
            for (type in kitTypes) {
                shouldThrow<IllegalArgumentException> { SyncControl.AppMessage(type) }
            }
            shouldThrow<IllegalArgumentException> {
                SyncControl.AppMessage("App.Thing", buildJsonObject { put("type", "Other") })
            }
        }
    })
