package com.calypsan.synckit.server.sample

import app.cash.sqldelight.db.SqlDriver
import app.cash.sqldelight.driver.native.NativeSqliteDriver
import co.touchlab.sqliter.DatabaseFileContext
import co.touchlab.sqliter.JournalMode
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.IO

private const val DIRECTORY = "/tmp"

internal actual val io: CoroutineDispatcher = Dispatchers.IO

internal actual fun openDatabase(name: String): SqlDriver =
    NativeSqliteDriver(
        schema = SampleDatabase.Schema,
        name = name,
        maxReaderConnections = 4,
        onConfiguration = { config ->
            config.copy(
                journalMode = JournalMode.WAL,
                extendedConfig = config.extendedConfig.copy(basePath = DIRECTORY, busyTimeout = 5_000),
            )
        },
    )

internal actual fun pathOf(name: String): String = "$DIRECTORY/$name"

internal actual fun deleteDatabase(name: String) = DatabaseFileContext.deleteDatabase(name, DIRECTORY)
