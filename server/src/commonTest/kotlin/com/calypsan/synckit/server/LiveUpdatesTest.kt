package com.calypsan.synckit.server

import com.calypsan.synckit.contract.SyncControl
import com.calypsan.synckit.contract.SyncEvent
import com.calypsan.synckit.contract.SyncFrame
import com.calypsan.synckit.contract.SyncResult
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.channels.produce
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.serialization.json.Json

private val HEARTBEAT = control(SyncControl.Heartbeat)
private val LOOK = control(SyncControl.DataChanged)

private fun control(message: SyncControl) =
    SyncFrame(domain = SyncFrame.CONTROL, json = Json.encodeToString(SyncControl.serializer(), message))

private fun SyncFrame.event(): SyncEvent<Note> = Json.decodeFromString(SyncEvent.serializer(Note.serializer()), json)

/** Connects as [owner], and is connected when it returns. */
private suspend fun CoroutineScope.connect(
    server: Editing,
    owner: String = "ann",
): ReceiveChannel<SyncFrame> {
    val frames = produce(capacity = Channel.UNLIMITED) { server.live.listen(owner).collect { send(it) } }
    frames.receive() shouldBe HEARTBEAT
    return frames
}

/** What [server]'s devices hear while [block] runs, without the heartbeat each connection begins with. */
private suspend fun hearing(
    server: Editing,
    owner: String = "ann",
    block: suspend () -> Unit,
): List<SyncFrame> =
    coroutineScope {
        val frames = connect(server, owner)
        block()
        val last = "last after ${server.store.revision}"
        val _ = server.edits.change(owner, last, server.tags, last) { SyncResult.Success(Note(last)) }
        val heard = untilLast { frames.receive() }
        frames.cancel()
        heard
    }

/** Takes frames until the one about a tag. */
private suspend fun untilLast(next: suspend () -> SyncFrame): List<SyncFrame> =
    buildList {
        while (true) {
            val frame = next()
            if (frame.domain == "tags") break
            add(frame)
        }
    }

class LiveUpdatesTest :
    FunSpec({
        test("every change goes out as it is saved, in order, with its number and its edit") {
            val server = Editing()
            val heard =
                hearing(server) {
                    val _ = server.write("e1", "A")
                    val _ = server.rewrite("e2", "B")
                    val _ = server.delete("e3")
                }
            heard.map { it.domain to it.revision } shouldBe ["notes" to 1L, "notes" to 2L, "notes" to 3L]
            heard.map { it.event() } shouldBe
                [
                    SyncEvent.Created("n", 1, NOW, "e1", Note("n", 1, "A")),
                    SyncEvent.Updated("n", 2, NOW, "e2", Note("n", 2, "B")),
                    SyncEvent.Deleted("n", 3, NOW, "e3"),
                ]
        }

        test("nothing goes out for an edit that changed nothing") {
            val server = Editing()
            val _ = server.write("e1", "A")
            hearing(server) {
                val _ = server.write("e1", "A")
                val _ = server.write("e2", "A")
                val _ = server.edits.delete("ann", "e3", server.notes, "never")
                val _ = server.edits.change("ann", "e4", server.notes, "never") { NOT_THERE }
            } shouldBe []
        }

        test("a person only hears of their own, on every device they have connected") {
            val server = Editing()
            coroutineScope {
                val first = connect(server)
                val second = connect(server)
                val hers = hearing(server, owner = "bea") { val _ = server.write("e1", "A") }
                hers shouldBe []
                first.receive().event().id shouldBe "n"
                second.receive().event().id shouldBe "n"
                first.cancel()
                second.cancel()
            }
        }

        test("the next edit is not begun before the last one has gone out") {
            val server = Editing()
            coroutineScope {
                val frames = connect(server)
                repeat(20) { i ->
                    launch {
                        val _ =
                            server.edits.change("ann", "e$i", server.notes, "n$i") { SyncResult.Success(Note("n$i")) }
                    }
                }
                List(20) { frames.receive().revision } shouldBe (1L..20L).toList()
                frames.cancel()
            }
        }

        test("a device that falls too far behind is let go of after what it was still owed, and can connect again") {
            val server = Editing(mostWaiting = 2)
            val mayGoOn = CompletableDeferred<Unit>()
            val begun = CompletableDeferred<Unit>()
            val heard = mutableListOf<Long?>()
            coroutineScope {
                val connection =
                    launch {
                        server.live.listen("ann").collect { frame ->
                            val _ = begun.complete(Unit)
                            mayGoOn.await()
                            heard += frame.revision
                        }
                    }
                begun.await()
                for (i in 1..4) server.write("e$i", "text $i") shouldBe SyncResult.Success(Unit)
                val _ = mayGoOn.complete(Unit)
                connection.join()
            }
            heard shouldBe [null, 1L, 2L]
            hearing(server) { val _ = server.write("e5", "B") }.map { it.revision } shouldBe [5L]
        }

        test("a device that has gone is forgotten") {
            val server = Editing()
            coroutineScope { connect(server).cancel() }
            server.live.listening shouldBe 0
        }

        test("when an edit breaks off, devices are asked to look, because it may have been saved after all") {
            val server = Editing()
            hearing(server) {
                server.noteRows.saveTrouble = IllegalStateException("the disk is full")
                shouldThrow<IllegalStateException> { server.write("e1", "A") }
                server.noteRows.saveTrouble = null
            } shouldBe [LOOK]
            hearing(server) { breakOff(server) } shouldBe [LOOK]
        }

        test("an edit that was saved before it broke off counts once when it comes again, and is not told twice") {
            for (trouble in [IllegalStateException("no answer"), CancellationException("stopped")]) {
                val server = Editing()
                hearing(server) {
                    server.store.onSaved = { throw trouble }
                    shouldThrow<IllegalStateException> { server.write("e1", "A") } shouldBe trouble
                    server.store.onSaved = {}
                    server.note() shouldBe Note("n", 1, "A")
                    server.write("e1", "A") shouldBe SyncResult.Success(Unit)
                    server.store.revision shouldBe 1
                } shouldBe [LOOK]
            }
        }

        test("there has to be room for a change") {
            shouldThrow<IllegalArgumentException> { LiveUpdates(Json, mostWaiting = 0) }
        }
    })

/** Saves an edit whose device goes before it hears of that. */
private suspend fun breakOff(server: Editing) =
    coroutineScope {
        val saved = CompletableDeferred<Unit>()
        server.store.onSaved = {
            val _ = saved.complete(Unit)
            awaitCancellation()
        }
        val stopped = launch { val _ = server.write("e9", "B") }
        saved.await()
        stopped.cancelAndJoin()
        server.store.onSaved = {}
    }
