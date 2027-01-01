package com.calypsan.synckit.client

import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.flow.Flow

/** The app's connection to its server. */
interface SyncServer {
    /**
     * Which domains have anything above the revision given for them, deleted rows included. A domain the server doesn't
     * have is left out.
     *
     * For a server that can't tell, leave this as it is, or return all the names: each domain is then asked for.
     */
    suspend fun changes(cursors: Map<String, Long>): SyncResult<Set<String>> = SyncResult.Success(cursors.keys)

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

    /**
     * Opens a live connection, on which the server sends each change as it happens. Null if there is none to be had; the
     * device then finds out at its next look.
     *
     * The first frame says that the server is listening, normally with a heartbeat: every change from then on has to come.
     * So the server must send it after it has begun to listen, not before. Changes have to come in the order of their
     * revisions: an older one that came after a delete would bring the row back until the next look.
     *
     * The flow ends or throws when the connection does, also when it has gone silent: noticing that is up to the app's
     * connection. Messages of the app's own can be picked out of the flow before it is returned.
     */
    fun live(): Flow<SyncFrame>? = null
}
