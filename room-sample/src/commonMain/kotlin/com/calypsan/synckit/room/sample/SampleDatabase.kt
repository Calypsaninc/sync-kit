package com.calypsan.synckit.room.sample

import androidx.room3.ConstructedBy
import androidx.room3.Dao
import androidx.room3.Database
import androidx.room3.Entity
import androidx.room3.Insert
import androidx.room3.PrimaryKey
import androidx.room3.Query
import androidx.room3.RoomDatabase
import androidx.room3.RoomDatabaseConstructor
import androidx.room3.Upsert
import com.calypsan.synckit.client.room.PassedOverRow
import com.calypsan.synckit.client.room.ProgressDao
import com.calypsan.synckit.client.room.ProgressRow
import com.calypsan.synckit.outbox.room.OutboxDao
import com.calypsan.synckit.outbox.room.QueuedEditRow
import com.calypsan.synckit.outbox.room.RepairRow

/** A table of the app's own, beside the kit's. */
@Entity
data class Note(
    @PrimaryKey val id: String,
    val text: String,
    val revision: Long = 0,
)

/** The app's own queries. */
@Dao
interface NoteDao {
    @Insert
    suspend fun insert(note: Note)

    @Query("SELECT * FROM Note ORDER BY id")
    suspend fun all(): List<Note>

    @Upsert
    suspend fun save(note: Note)

    @Query("DELETE FROM Note WHERE id = :id")
    suspend fun delete(id: String)

    @Query("SELECT revision FROM Note WHERE id = :id")
    suspend fun revisionOf(id: String): Long?
}

/** Reads the tables as the database has them, so a test can pin their form. */
@Dao
interface SchemaDao {
    @Query("SELECT sql FROM sqlite_master WHERE tbl_name = :table AND sql IS NOT NULL ORDER BY type DESC, name")
    suspend fun of(table: String): List<String>
}

/** An app's database, as an app would write it. */
@Database(
    entities = [Note::class, QueuedEditRow::class, RepairRow::class, ProgressRow::class, PassedOverRow::class],
    version = 1,
    exportSchema = false,
)
@ConstructedBy(SampleDatabaseConstructor::class)
abstract class SampleDatabase : RoomDatabase() {
    abstract fun notes(): NoteDao

    abstract fun outbox(): OutboxDao

    abstract fun progress(): ProgressDao

    abstract fun schema(): SchemaDao
}

/** Opens the database where there is no reflection, such as on iOS. */
@Suppress("NO_ACTUAL_FOR_EXPECT") // Room writes the actual ones.
expect object SampleDatabaseConstructor : RoomDatabaseConstructor<SampleDatabase> {
    override fun initialize(): SampleDatabase
}
