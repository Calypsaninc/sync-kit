package com.calypsan.synckit.contract

import kotlinx.serialization.Serializable
import kotlin.jvm.JvmInline

/**
 * What the ids in a fetch of particular rows are matched against: the row's own id, or a link the app names, such as the
 * notebook a note belongs to.
 *
 * A name both sides agree on, not a column: the server maps each one it accepts to its own storage, and answers
 * [SyncError.UnsupportedMatch] to the rest.
 */
@Serializable
@JvmInline
value class TargetedMatch(
    val name: String,
) {
    companion object {
        /** The row's own id. */
        val ID: TargetedMatch = TargetedMatch("id")
    }
}
