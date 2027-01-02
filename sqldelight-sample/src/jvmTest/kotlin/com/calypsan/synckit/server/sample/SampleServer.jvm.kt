package com.calypsan.synckit.server.sample

import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import java.io.File
import java.util.Properties

private val directory = File(System.getProperty("java.io.tmpdir"))

internal actual val io: CoroutineDispatcher = Dispatchers.IO

internal actual fun createDatabase(name: String): SqlDriver {
    val settings = Properties()
    val _ = settings.setProperty("journal_mode", "WAL")
    val _ = settings.setProperty("busy_timeout", "5000")
    return JdbcSqliteDriver("jdbc:sqlite:${directory.resolve(name)}", settings)
        .also { SampleDatabase.Schema.create(it).value }
}

internal actual fun deleteDatabase(name: String) {
    for (suffix in ["", "-wal", "-shm"]) directory.resolve(name + suffix).delete()
}
