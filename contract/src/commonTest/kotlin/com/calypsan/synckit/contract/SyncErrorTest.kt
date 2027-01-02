package com.calypsan.synckit.contract

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe

private const val DETAILS = """"correlationId":"c1","debugInfo":"why""""

/** Every error, with the details a server may add. */
private val everyError: List<Pair<SyncError, String>> =
    [
        SyncError.NotFound(domain = "notes", entityId = "n1", correlationId = "c1", debugInfo = "why") to
            """{"type":"SyncError.NotFound","domain":"notes","entityId":"n1",$DETAILS}""",
        SyncError.Deleted(domain = "notes", entityId = "n1", correlationId = "c1", debugInfo = "why") to
            """{"type":"SyncError.Deleted","domain":"notes","entityId":"n1",$DETAILS}""",
        SyncError.UnknownDomain(domain = "notes", correlationId = "c1", debugInfo = "why") to
            """{"type":"SyncError.UnknownDomain","domain":"notes",$DETAILS}""",
        SyncError.TooManyIds(requested = 300, maxIds = 200, correlationId = "c1", debugInfo = "why") to
            """{"type":"SyncError.TooManyIds","requested":300,"maxIds":200,$DETAILS}""",
        SyncError.UnsupportedMatch("notes", TargetedMatch("book_id"), correlationId = "c1", debugInfo = "why") to
            """{"type":"SyncError.UnsupportedMatch","domain":"notes","match":"book_id",$DETAILS}""",
    ]

/** Every error again, without those details. */
private val everyBareError: List<Pair<SyncError, String>> =
    [
        SyncError.NotFound(domain = "notes", entityId = "n1") to
            """{"type":"SyncError.NotFound","domain":"notes","entityId":"n1"}""",
        SyncError.Deleted(domain = "notes", entityId = "n1") to
            """{"type":"SyncError.Deleted","domain":"notes","entityId":"n1"}""",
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

        everyBareError.forEach { [error, json] ->
            test("${error.code} is written and read without details too") {
                wireJson.encodeToString(error) shouldBe json
                wireJson.decodeFromString<SyncError>(json) shouldBe error
            }
        }

        test("the codes stay as they are, because logs and stored edits hold them") {
            everyError.map { [error, _] -> error.code } shouldBe
                ["SYNC_NOT_FOUND", "SYNC_DELETED", "SYNC_UNKNOWN_DOMAIN", "SYNC_TOO_MANY_IDS", "SYNC_UNSUPPORTED_MATCH"]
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
