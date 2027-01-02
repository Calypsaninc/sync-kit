package com.calypsan.synckit.server.sample

import com.calypsan.synckit.contract.SyncPayload
import com.calypsan.synckit.server.SourceTable
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable

/** What devices get to see of a note. */
@Serializable
data class NoteRow(
    @SerialName("id") override val id: String,
    val text: String,
    override val revision: Long = 0,
    override val deletedAt: Long? = null,
) : SyncPayload

/** An app's table, as an app would write it for its own generated queries. */
class NoteTable(
    private val queries: NoteQueries,
) : SourceTable<NoteRow> {
    override fun above(
        owner: String,
        since: Long,
        limit: Int,
    ): List<NoteRow> =
        queries.above(owner = owner, since = since, limit = limit.toLong(), mapper = ::rowOf).executeAsList()

    override fun read(
        owner: String,
        ids: List<String>,
    ): List<NoteRow> = queries.byIds(owner, ids, ::rowOf).executeAsList()

    override fun revisions(
        owner: String,
        upTo: Long,
    ): Map<String, Long> = queries.revisions(owner, upTo).executeAsList().associate { [id, revision] -> id to revision }

    override fun save(
        owner: String,
        row: NoteRow,
    ) {
        val _ =
            queries.save(
                Note(owner = owner, id = row.id, text = row.text, revision = row.revision, deleted_at = row.deletedAt),
            )
    }

    override fun forgetDeleted(before: Long): Map<String, Long> {
        val highest = queries.highestDeleted(before).executeAsList().associate { it.owner to it.revision }
        val _ = queries.forgetDeleted(before)
        return highest
    }

    override fun stamped(
        row: NoteRow,
        revision: Long,
        deletedAt: Long?,
    ): NoteRow = row.copy(revision = revision, deletedAt = deletedAt, text = if (deletedAt == null) row.text else "")
}

@Suppress("UnusedParameter") // The queries hand over every column.
private fun rowOf(
    owner: String,
    id: String,
    text: String,
    revision: Long,
    deletedAt: Long?,
) = NoteRow(id = id, text = text, revision = revision, deletedAt = deletedAt)
