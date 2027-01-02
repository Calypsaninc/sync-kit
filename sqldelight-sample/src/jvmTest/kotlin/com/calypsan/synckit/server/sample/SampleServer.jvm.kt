package com.calypsan.synckit.server.sample

import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.jdbc.sqlite.JdbcSqliteDriver
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import java.io.File
import java.util.Properties

private val directory = File(System.getProperty("java.io.tmpdir"))

internal actual val io: CoroutineDispatcher = Dispatchers.IO

internal actual fun openDatabase(name: String): SqlDriver {
    val settings = Properties()
    val _ = settings.setProperty("journal_mode", "WAL")
    val _ = settings.setProperty("busy_timeout", "5000")
    return JdbcSqliteDriver("jdbc:sqlite:${pathOf(name)}", settings, SampleDatabase.Schema)
}

internal actual fun pathOf(name: String): String = directory.resolve(name).path

internal actual fun deleteDatabase(name: String) {
    for (suffix in ["", "-wal", "-shm"]) directory.resolve(name + suffix).delete()
}
