package com.calypsan.synckit.server.sample

import com.calypsan.synckit.contract.SyncResult
import com.calypsan.synckit.outbox.EditKind
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlin.random.Random
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds

private const val ROUNDS = 60

/** The whole client against the whole server, on a real database. */
class EndToEndTest :
    FunSpec({
        /** Runs [block] against a new server, and stops every device that it started. */
        suspend fun withServer(block: suspend CoroutineScope.(SampleServer) -> Unit) {
            val server = SampleServer.open()
            try {
                coroutineScope {
                    block(server)
                    coroutineContext.cancelChildren()
                }
            } finally {
                server.close()
            }
        }

        suspend fun CoroutineScope.start(
            server: SampleServer,
            person: String = "ann",
        ): Device {
            val device = Device.signedIn(server, person)
            launch { device.run() }
            val _ = device.syncNow()
            return device
        }

        test("what is done on one device shows on the other") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.add("n", "A")
                eventually(tablet::shown) { tablet.shown() == mapOf("n" to "A") }
                tablet.rewrite("n", "B")
                eventually(phone::shown) { phone.shown() == mapOf("n" to "B") }
                phone.delete("n")
                eventually(tablet::shown) { tablet.shown().isEmpty() }
            }
        }

        test("nobody sees anything of anybody else, even under the same id") {
            withServer { server ->
                val anns = start(server, "ann")
                val beas = start(server, "bea")
                anns.add("n", "Ann's")
                beas.add("n", "Bea's")
                eventually({ server.shown("ann") to server.shown("bea") }) {
                    server.shown("ann").isNotEmpty() && server.shown("bea").isNotEmpty()
                }
                val _ = anns.syncNow()
                val _ = beas.syncNow()
                anns.shown() shouldBe mapOf("n" to "Ann's")
                beas.shown() shouldBe mapOf("n" to "Bea's")
                // A new device has nothing of its own, so it shows just what the server gives this person.
                start(server, "ann").shown() shouldBe mapOf("n" to "Ann's")
                start(server, "bea").shown() shouldBe mapOf("n" to "Bea's")
            }
        }

        test("a new device gets everything, over many pages") {
            withServer { server ->
                repeat(1_000) { i ->
                    val _ = server.edits.change("ann", "e$i", server.notes, "n$i") { SyncResult.Success(NoteRow("n$i", "$i")) }
                }
                start(server).shown() shouldBe (0..<1_000).associate { "n$it" to "$it" }
            }
        }

        test("what was done offline on both devices comes together") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.goOffline()
                tablet.goOffline()
                phone.add("p", "from the phone")
                phone.rewrite("p", "from the phone, changed")
                tablet.add("t", "from the tablet")
                phone.comeBack()
                tablet.comeBack()
                val all = mapOf("p" to "from the phone, changed", "t" to "from the tablet")
                eventually({ phone.shown() to tablet.shown() }) { phone.shown() == all && tablet.shown() == all }
                server.shown() shouldBe all
            }
        }

        test("an edit whose answer was lost counts once, and doesn't undo what came after it") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.add("n", "first")
                eventually(tablet::shown) { tablet.shown() == mapOf("n" to "first") }
                phone.connection.losesAnswers = true
                val edit = phone.rewrite("n", "from the phone")
                eventually(server::shown) { server.shown() == mapOf("n" to "from the phone") }
                eventually(tablet::shown) { tablet.shown() == mapOf("n" to "from the phone") }
                tablet.rewrite("n", "newer, from the tablet")
                eventually(server::shown) { server.shown() == mapOf("n" to "newer, from the tablet") }
                phone.comeBack()
                eventually(phone::shown) { !phone.hasUnsent() && phone.shown() == mapOf("n" to "newer, from the tablet") }
                server.shown() shouldBe mapOf("n" to "newer, from the tablet")
                (
                    phone.connection.sent.value
                        .count { it == edit } > 1
                ) shouldBe true
                phone.outbox.givenUp().first() shouldBe []
            }
        }

        for (isSaved in [false, true]) {
            val moment = if (isSaved) "just after" else "just before"
            test("an edit counts once if the app is closed $moment the server saves it") {
                withServer { server ->
                    val phone = Device.signedIn(server)
                    val running = launch { phone.run() }
                    phone.add("n", "A")
                    eventually(server::shown) { server.shown() == mapOf("n" to "A") && !phone.hasUnsent() }
                    val arrived = CompletableDeferred<Unit>()
                    val stuck: suspend () -> Unit = {
                        val _ = arrived.complete(Unit)
                        awaitCancellation()
                    }
                    if (isSaved) phone.connection.onTheWayBack = stuck else phone.connection.onTheWayThere = stuck
                    val edit = phone.rewrite("n", "B")
                    eventually({ "the edit never got $moment being saved" }) { arrived.isCompleted }
                    running.cancelAndJoin()
                    server.shown() shouldBe mapOf("n" to if (isSaved) "B" else "A")

                    val _ =
                        server.edits.change("ann", "another device's", server.notes, "n") {
                            SyncResult.Success(NoteRow("n", "C"))
                        }
                    val last = mapOf("n" to if (isSaved) "C" else "B")
                    val again = phone.reopened()
                    launch { again.run() }
                    eventually(again::shown) { !again.hasUnsent() && again.shown() == last }
                    again.connection.sent.value shouldBe [edit]
                    server.shown() shouldBe last
                    server.store
                        .read { server.notes.table.read("ann", ["n"]) }
                        .single()
                        .revision shouldBe 3
                }
            }
        }

        test("what was deleted stays deleted: an offline edit of it is refused, and the device lets go of it") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.add("n", "A")
                eventually(tablet::shown) { tablet.shown() == mapOf("n" to "A") }
                tablet.goOffline()
                tablet.rewrite("n", "B")
                phone.delete("n")
                eventually(server::shown) { server.shown().isEmpty() }
                tablet.comeBack()
                eventually(tablet::shown) { tablet.shown().isEmpty() }
                val refused =
                    tablet.outbox
                        .givenUp()
                        .first()
                        .single()
                refused.kind shouldBe EditKind.UPDATE
                refused.lastError shouldBe "SYNC_DELETED"
                server.shown() shouldBe emptyMap()
            }
        }

        test("a device that was away for longer than deletes are remembered still loses what was deleted") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.add("gone", "A")
                phone.add("here", "B")
                eventually(tablet::shown) { tablet.shown().size == 2 }
                tablet.goOffline()
                phone.delete("gone")
                eventually(server::shown) { server.shown().size == 1 }
                server.ahead = 91.days
                server.edits.forgetDeleted([server.notes])
                server.store.read { server.notes.table.read("ann", ["gone"]) } shouldBe []
                tablet.comeBack()
                eventually(tablet::shown) { tablet.shown() == mapOf("here" to "B") }
            }
        }

        test("after a backup was restored every device has what the backup has, and can go on") {
            withServer { server ->
                val phone = start(server)
                val tablet = start(server)
                phone.add("old", "in the backup")
                eventually(tablet::shown) { tablet.shown().size == 1 }
                val backup = server.copy()
                try {
                    phone.rewrite("old", "after the backup")
                    phone.add("new", "after the backup")
                    eventually(tablet::shown) { tablet.shown().size == 2 && "in the backup" !in tablet.shown().values }
                    [phone, tablet].forEach { it.goOffline() }
                    tablet.add("unsent", "made while it was down")
                    backup.edits.startNewHistory("second")
                    for (device in [phone, tablet]) {
                        device.connection.server = backup
                        device.comeBack()
                    }
                    val all = mapOf("old" to "in the backup", "unsent" to "made while it was down")
                    eventually({ phone.shown() to tablet.shown() }) { phone.shown() == all && tablet.shown() == all }
                    backup.shown() shouldBe all
                } finally {
                    [phone, tablet].forEach { it.goOffline() }
                    backup.close()
                }
            }
        }

        for (seed in 1..4) {
            test("whatever happens, in the end everybody has the same ($seed)") {
                withServer { server ->
                    val random = Random(seed)
                    val devices = List(3) { start(server) }
                    val others = start(server, "bea")
                    devices
                        .mapIndexed { number, device ->
                            val own = Random(random.nextInt())
                            launch(io) { repeat(ROUNDS) { round -> device.doSomething(own, "$number.$round") } }
                        }.joinAll()
                    others.add("hers", "alone")
                    for (device in devices) device.comeBack()
                    eventually({ devices.map { it.shown() } + server.shown() }) {
                        devices.none { it.hasUnsent() } && devices.all { it.shown() == server.shown() }
                    }
                    eventually(others::shown) { server.shown("bea") == mapOf("hers" to "alone") }
                    others.shown() shouldBe mapOf("hers" to "alone")
                }
            }
        }
    })

/** One of the things that can happen to a device, as [random] has it. A new item always gets an id of its own. */
private suspend fun Device.doSomething(
    random: Random,
    text: String,
) {
    val some = shown().keys.sorted().randomOrNull(random)
    when (random.nextInt(10)) {
        0 -> goOffline()
        1, 2 -> comeBack()
        3 -> connection.losesAnswers = true
        4 -> some?.let { delete(it) }
        5, 6 -> add(text, text)
        else -> some?.let { rewrite(it, text) }
    }
    delay(random.nextInt(10).milliseconds)
}
