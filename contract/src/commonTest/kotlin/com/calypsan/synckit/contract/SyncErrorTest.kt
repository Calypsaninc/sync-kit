package com.calypsan.synckit.contract

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe

private val everyError: List<Pair<SyncError, String>> =
    [
        SyncError.NotFound(domain = "notes", entityId = "n1", correlationId = "c1", debugInfo = "gone") to
            """{"type":"SyncError.NotFound","domain":"notes","entityId":"n1","correlationId":"c1","debugInfo":"gone"}""",
        SyncError.UnknownDomain(domain = "notes") to """{"type":"SyncError.UnknownDomain","domain":"notes"}""",
        SyncError.TooManyIds(requested = 300, maxIds = 200) to
            """{"type":"SyncError.TooManyIds","requested":300,"maxIds":200}""",
        SyncError.UnsupportedMatch(domain = "notes", match = TargetedMatch("book_id")) to
            """{"type":"SyncError.UnsupportedMatch","domain":"notes","match":"book_id"}""",
    ]

class SyncErrorTest :
    FunSpec({
        everyError.forEach { [error, json] ->
            test("${error.code} is written and read as it always was") {
                wireJson.encodeToString(error) shouldBe json
                wireJson.decodeFromString<SyncError>(json) shouldBe error
            }
        }

        test("the codes stay as they are, because logs and stored edits hold them") {
            everyError.map { [error, _] -> error.code } shouldBe
                ["SYNC_NOT_FOUND", "SYNC_UNKNOWN_DOMAIN", "SYNC_TOO_MANY_IDS", "SYNC_UNSUPPORTED_MATCH"]
        }

        test("each is the server's own no") {
            everyError.map { [error, _] -> error.meaning }.distinct() shouldBe [FailureMeaning.REFUSED]
        }

        test("an edit may have landed unless it never arrived or was refused") {
            FailureMeaning.entries.filterNot { it.mayHaveLanded } shouldContainExactlyInAnyOrder
                [FailureMeaning.NOT_DELIVERED, FailureMeaning.REFUSED]
        }

        test("a match is its bare name on the wire, known to this version or not") {
            wireJson.encodeToString(TargetedMatch.ID) shouldBe "\"id\""
            wireJson.decodeFromString<TargetedMatch>("\"collection_id\"") shouldBe TargetedMatch("collection_id")
        }
    })
