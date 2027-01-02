package com.calypsan.synckit.client

import com.calypsan.synckit.contract.Changes
import com.calypsan.synckit.contract.DigestComputer
import com.calypsan.synckit.contract.DomainDigest
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncPage
import com.calypsan.synckit.contract.SyncResult
import kotlinx.coroutines.flow.Flow

/** The app's connection to its server. */
interface SyncServer {
    /**
     * What is new above the revision given for each domain.
     *
     * For a server that can't tell, leave this as it is, or return all the names: each domain is then asked for.
     */
    suspend fun changes(cursors: Map<String, Long>): SyncResult<Changes> = SyncResult.Success(Changes(cursors.keys))

    /**
     * For each domain the fingerprint of its rows up to the revision given for it, made with [DigestComputer]. Only rows
     * that are there count, not deleted ones. A domain that is left out is not compared.
     *
     * The device asks once a day. Where the answer isn't what it has itself, it reads the whole domain again.
     */
    suspend fun digests(cursors: Map<String, Long>): SyncResult<Map<String, DomainDigest>> =
        SyncResult.Success(emptyMap())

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
