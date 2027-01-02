package com.calypsan.synckit.server.sample

import app.cash.sqldelight.db.QueryResult
import app.cash.sqldelight.db.SqlDriver
import com.calypsan.synckit.contract.SyncDomainKey
import com.calypsan.synckit.server.LiveUpdates
import com.calypsan.synckit.server.ServedDomain
import com.calypsan.synckit.server.SyncAnswers
import com.calypsan.synckit.server.SyncEdits
import com.calypsan.synckit.server.sqldelight.SqlDelightServerStore
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.serialization.json.Json
import kotlin.random.Random
import kotlin.time.Clock
import kotlin.time.Duration

/** Where the tests may block. */
internal expect val io: CoroutineDispatcher

/** The database in the file called [name], which is made if it isn't there. */
internal expect fun openDatabase(name: String): SqlDriver

/** Where the file called [name] is. */
internal expect fun pathOf(name: String): String

/** Removes the file called [name], and what SQLite keeps beside it. */
internal expect fun deleteDatabase(name: String)

/** The server of an app that has notes, with a database of its own in a file. */
internal class SampleServer private constructor(
    private val file: String,
    val driver: SqlDriver,
    val store: SqlDelightServerStore,
) {
    val database = SampleDatabase(driver)
    val notes = ServedDomain(SyncDomainKey("notes", NoteRow.serializer()), NoteTable(database.noteQueries))
    val live = LiveUpdates(Json)

    /** How far its clock is ahead of the real one. */
    var ahead = Duration.ZERO
    private val clock =
        object : Clock {
            override fun now() = Clock.System.now() + ahead
        }
    val edits = SyncEdits(store, clock, live)
    val answers = SyncAnswers([notes], store, Json)

    /** How the store's own tables and indexes were made. */
    fun schema(): List<String> =
        driver
            .executeQuery(
                identifier = null,
                sql = "SELECT sql FROM sqlite_master WHERE name LIKE 'sync%' ORDER BY sql",
                mapper = { rows ->
                    QueryResult.Value(buildList { while (rows.next().value) add(rows.getString(0).orEmpty()) })
                },
                parameters = 0,
            ).value

    fun close() {
        driver.close()
        deleteDatabase(file)
    }

    /** Another server, begun with a copy of everything this one has now. */
    suspend fun copy(): SampleServer {
        val copy = newFile()
        val _ =
            driver
                .execute(identifier = null, sql = "VACUUM INTO ?", parameters = 1) { bindString(0, pathOf(copy)) }
                .value
        return open(copy)
    }

    /** This server after it was stopped and started again, on the same file. */
    suspend fun restarted(): SampleServer {
        driver.close()
        return open(file)
    }

    companion object {
        suspend fun open(file: String = newFile()): SampleServer {
            val driver = openDatabase(file)
            return SampleServer(file, driver, SqlDelightServerStore.open(driver, io))
        }

        private fun newFile() = "sync-kit-${Random.nextLong().toULong()}.db"
    }
}
