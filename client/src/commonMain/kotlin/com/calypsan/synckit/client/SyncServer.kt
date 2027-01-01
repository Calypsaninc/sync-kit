package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult

/** The app's connection to its server. */
fun interface SyncServer {
    /**
     * The next rows of [domain] with a revision above [since], lowest first and deleted ones included, at most [limit] of
     * them.
     */
    suspend fun pull(
        domain: String,
        since: Long,
        limit: Int,
    ): SyncResult<SyncPage>
}
