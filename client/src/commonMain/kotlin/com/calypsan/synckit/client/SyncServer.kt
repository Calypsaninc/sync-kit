package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult

/** The app's connection to its server. */
interface SyncServer {
    /**
     * The next rows of [domain] with a revision above [since], lowest first and deleted ones included, at most [limit] of
     * them.
     */
    suspend fun pull(
        domain: String,
        since: Long,
        limit: Int,
    ): SyncResult<SyncPage>

    /**
     * The rows of [domain] with these [ids] as they are now, in one page. A deleted row may be given as such or left out;
     * one that is left out counts as gone.
     */
    suspend fun read(
        domain: String,
        ids: List<String>,
    ): SyncResult<SyncPage>
}
