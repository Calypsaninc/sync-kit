package com.calypsan.synckit.contract

import kotlinx.serialization.Serializable

/** What a server says when it is asked what changed. */
@Serializable
data class Changes(
    /**
     * The domains with anything above the revision given for them, deleted rows included. A domain the server doesn't have
     * is left out.
     */
    val domains: Set<String>,
    /**
     * Names the server's history of revisions. It has to be another one after a backup was restored, because revisions are
     * then given out a second time. So it can't come out of the backup itself. A device that knew another one reads
     * everything again. Null if the server has none.
     */
    val history: String? = null,
    /**
     * For each domain that no longer remembers all its deleted rows, the highest revision of one that it forgot. A device
     * that hadn't come that far reads the domain again, because it may have missed a delete.
     */
    val forgottenUpTo: Map<String, Long> = emptyMap(),
)
