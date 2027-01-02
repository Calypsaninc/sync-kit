package com.calypsan.synckit.server.sqldelight

import app.cash.sqldelight.TransacterImpl
import app.cash.sqldelight.db.QueryResult
import app.cash.sqldelight.db.SqlCursor
import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.db.SqlPreparedStatement
import com.calypsan.synckit.server.ServerStore
import kotlinx.coroutines.withContext
import kotlin.coroutines.CoroutineContext

private const val CREATE_STATE =
    "CREATE TABLE IF NOT EXISTS sync_state (" +
        "id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1), revision INTEGER NOT NULL, history TEXT)"
private const val FILL_STATE = "INSERT OR IGNORE INTO sync_state (id, revision, history) VALUES (1, 0, NULL)"
private const val CREATE_ACCEPTED_EDIT =
    "CREATE TABLE IF NOT EXISTS sync_accepted_edit (" +
        "owner TEXT NOT NULL, edit_id TEXT NOT NULL, accepted_at INTEGER NOT NULL, " +
        "PRIMARY KEY (owner, edit_id)) WITHOUT ROWID"
private const val INDEX_ACCEPTED_EDIT =
    "CREATE INDEX IF NOT EXISTS sync_accepted_edit_by_time ON sync_accepted_edit (accepted_at)"
private const val CREATE_FORGOTTEN =
    "CREATE TABLE IF NOT EXISTS sync_forgotten (" +
        "owner TEXT NOT NULL, domain TEXT NOT NULL, revision INTEGER NOT NULL, PRIMARY KEY (owner, domain)) WITHOUT ROWID"

private const val TOUCH = "UPDATE sync_state SET id = 1 WHERE id = 1"
private const val COUNT_ON = "UPDATE sync_state SET revision = revision + 1 WHERE id = 1"
private const val REVISION = "SELECT revision FROM sync_state WHERE id = 1"
private const val HISTORY = "SELECT history FROM sync_state WHERE id = 1"
private const val SAVE_HISTORY = "UPDATE sync_state SET history = ? WHERE id = 1"
private const val FIND_EDIT = "SELECT 1 FROM sync_accepted_edit WHERE owner = ? AND edit_id = ?"
private const val REMEMBER =
    "INSERT OR REPLACE INTO sync_accepted_edit (owner, edit_id, accepted_at) VALUES (?, ?, ?)"
private const val FORGET_EDITS = "DELETE FROM sync_accepted_edit WHERE accepted_at < ?"
private const val FORGOTTEN = "SELECT domain, revision FROM sync_forgotten WHERE owner = ?"
private const val SAVE_FORGOTTEN = "INSERT OR REPLACE INTO sync_forgotten (owner, domain, revision) VALUES (?, ?, ?)"

/**
 * A [ServerStore] in the app's own SQLDelight database. It keeps three small tables there, whose names begin with
 * `sync_`, and creates them itself if they are missing: the app's schema and migrations need not mention them.
 *
 * Transactions of the app's own database, made with the same [SqlDriver], take part in those of this store. If one fails
 * inside a [write], the whole write fails, even if the app catches what was thrown.
 *
 * On native targets everything here takes turns, reads too: SQLDelight's driver has one connection for transactions.
 */
class SqlDelightServerStore private constructor(
    private val driver: SqlDriver,
    private val io: CoroutineContext,
) : ServerStore {
    private val transacter = object : TransacterImpl(driver) {}

    override suspend fun <R> read(block: () -> R): R = withContext(io) { transacter.transactionWithResult { block() } }

    override suspend fun <R> write(block: () -> R): R =
        withContext(io) {
            var isRolledBack = false
            val result =
                transacter.transactionWithResult {
                    afterRollback { isRolledBack = true }
                    // A transaction that reads first can't always begin to write when somebody else has written meanwhile.
                    // One that begins by writing waits for them instead.
                    execute(TOUCH)
                    block()
                }
            // SQLDelight doesn't throw for this, and it would pass for saved.
            check(!isRolledBack) { "A transaction inside this one failed or was rolled back, and took all of it along" }
            result
        }

    override fun nextRevision(): Long {
        execute(COUNT_ON)
        return query(REVISION) { it.getLong(0) }.single() ?: error("sync_state has no revision")
    }

    override fun isRemembered(
        owner: String,
        editId: String,
    ): Boolean = query(FIND_EDIT, owner, editId) { true }.isNotEmpty()

    override fun remember(
        owner: String,
        editId: String,
        at: Long,
    ) {
        execute(REMEMBER, owner, editId, at)
    }

    override fun forgetEdits(before: Long) {
        execute(FORGET_EDITS, before)
    }

    override fun forgottenUpTo(owner: String): Map<String, Long> =
        query(FORGOTTEN, owner) { row -> row.getString(0).orEmpty() to (row.getLong(1) ?: 0) }.toMap()

    override fun saveForgottenUpTo(
        owner: String,
        domain: String,
        revision: Long,
    ) {
        execute(SAVE_FORGOTTEN, owner, domain, revision)
    }

    override fun history(): String? = query(HISTORY) { it.getString(0) }.single()

    override fun saveHistory(name: String) {
        execute(SAVE_HISTORY, name)
    }

    private fun execute(
        sql: String,
        vararg values: Any,
    ) {
        val _ = driver.execute(identifier = null, sql = sql, parameters = values.size) { bindAll(values) }.value
    }

    private fun <R> query(
        sql: String,
        vararg values: Any,
        read: (SqlCursor) -> R,
    ): List<R> =
        driver
            .executeQuery(
                identifier = null,
                sql = sql,
                mapper = { cursor -> QueryResult.Value(buildList { while (cursor.next().value) add(read(cursor)) }) },
                parameters = values.size,
            ) { bindAll(values) }
            .value

    private fun SqlPreparedStatement.bindAll(values: Array<out Any>) {
        values.forEachIndexed { index, value ->
            if (value is Long) bindLong(index, value) else bindString(index, value.toString())
        }
    }

    companion object {
        /**
         * Opens the store in the database behind [driver], which has to be a file: a database in memory has one connection,
         * and can't keep what runs at the same time apart. [io] is where it may block, such as `Dispatchers.IO`.
         */
        suspend fun open(
            driver: SqlDriver,
            io: CoroutineContext,
        ): SqlDelightServerStore {
            val store = SqlDelightServerStore(driver, io)
            withContext(io) {
                store.transacter.transaction {
                    [CREATE_STATE, FILL_STATE, CREATE_ACCEPTED_EDIT, INDEX_ACCEPTED_EDIT, CREATE_FORGOTTEN].forEach {
                        store.execute(it)
                    }
                }
            }
            return store
        }
    }
}
