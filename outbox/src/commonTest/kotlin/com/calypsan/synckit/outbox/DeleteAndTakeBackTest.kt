package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

private val list = ItemRef("notes", "list")

private suspend fun Device.createList() = edit("list", item = "list", kind = EditKind.CREATE)

private suspend fun Device.addEntry() = edit("entry", item = "entry", kind = EditKind.CREATE, needs = [list])

private suspend fun Device.sendAll() {
    answer = { accepted }
    repeat(5) { val _ = outbox.sendWave() }
}

private suspend fun Device.fail(meaning: FailureMeaning) {
    answer = { failing(meaning) }
    val _ = outbox.sendWave()
    sent.clear()
}

/** Everything still stored, whatever its state. */
private suspend fun Device.queued() = EditState.entries.flatMap { store.edits("ann", it) }.map { it.payload }

/** Starts sending, runs [meanwhile] while the first edit is on its way, and then lets the server answer [meaning]. Returns that wave. */
private suspend fun Device.whileSending(
    meaning: FailureMeaning?,
    meanwhile: suspend () -> Unit,
): Wave {
    val onItsWay = CompletableDeferred<Unit>()
    val mayAnswer = CompletableDeferred<Unit>()
    answer = {
        onItsWay.complete(Unit)
        mayAnswer.await()
        if (meaning == null) accepted else failing(meaning)
    }
    return coroutineScope {
        val wave = async { outbox.sendWave() }
        onItsWay.await()
        meanwhile()
        mayAnswer.complete(Unit)
        wave.await()
    }
}

class DeleteAndTakeBackTest :
    FunSpec({
        context("deleting an item the server has") {
            test("the delete is sent in place of what was queued about it, given-up edits included") {
                val device = device()
                device.edit("refused", item = "list")
                device.fail(FailureMeaning.REFUSED)
                device.edit("rename", item = "list")
                device.edit("elsewhere", item = "other")
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"elsewhere\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("if the change on the device fails, nothing is queued or removed") {
                val device = device()
                device.edit("rename", item = "list")
                shouldThrow<IllegalStateException> { device.delete("list") { error("disk full") } }
                device.queued() shouldBe ["\"rename\""]
            }

            test("an upsert that was cut off goes again before the delete, or it could bring the item back") {
                val device = device()
                device.edit("upsert", item = "list", kind = EditKind.UPSERT)
                device.answer = {
                    device.delete("list").shouldNotBeNull()
                    throw CancellationException("stopped")
                }
                shouldThrow<CancellationException> { device.outbox.sendWave() }
                device.sent.clear()
                device.sendAll()
                device.sent shouldBe ["\"upsert\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("the delete is still sent if the upsert on its way is refused") {
                val device = device()
                device.edit("upsert", item = "list", kind = EditKind.UPSERT)
                val _ = device.whileSending(FailureMeaning.REFUSED) { device.delete("list").shouldNotBeNull() }
                device.sendAll()
                device.sent shouldBe ["\"upsert\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("the delete is still sent if a creation was queued behind the upsert on its way") {
                val device = device()
                device.edit("upsert", item = "list", kind = EditKind.UPSERT)
                val _ =
                    device.whileSending(meaning = null) {
                        device.createList()
                        device.delete("list").shouldNotBeNull()
                    }
                device.sendAll()
                device.sent shouldBe ["\"upsert\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("an upsert that never left is dropped, and the delete still goes") {
                val device = device()
                device.edit("upsert", item = "list", kind = EditKind.UPSERT)
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
            }

            test("deleting it twice sends one delete, and a refused delete can be made again") {
                val device = device()
                device.delete("list").shouldNotBeNull()
                device.delete("list") shouldBe null
                device.queued() shouldBe ["\"delete list\""]
                device.fail(FailureMeaning.REFUSED)
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
            }

            test("a plain edit can't be a delete, which would leave the rest queued") {
                val device = device()
                shouldThrow<IllegalArgumentException> { device.edit("gone", kind = EditKind.DELETE) }
            }
        }

        context("deleting an item made on this device") {
            test("if its creation never left, the server hears nothing, and what waited for it is gone") {
                val device = device()
                device.createList()
                device.edit("rename", item = "list")
                device.addEntry()
                device.delete("list") shouldBe null
                device.queued().shouldBeEmpty()
                device.outbox.repairs("ann").map { it.item } shouldBe [ItemRef("notes", "entry")]
            }

            test("the same goes for a creation the server refused") {
                val device = device()
                device.createList()
                device.addEntry()
                device.fail(FailureMeaning.REFUSED)
                device.delete("list") shouldBe null
                device.queued().shouldBeEmpty()
            }

            test("if its creation may have landed, that is sent again first, and then the delete") {
                val device = device()
                device.createList()
                device.addEntry()
                device.fail(FailureMeaning.NO_ANSWER)
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
            }

            test("if its creation was given up but may have landed, only the delete is sent") {
                val device = device()
                device.createList()
                device.fail(FailureMeaning.UNREADABLE_ANSWER)
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
            }

            test("if sending its creation was cut off and it was refused later, the delete is still sent") {
                val device = device()
                device.createList()
                device.answer = { throw CancellationException("stopped") }
                shouldThrow<CancellationException> { device.outbox.sendWave() }
                device.fail(FailureMeaning.REFUSED)
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
            }

            test("while its creation is on its way, the delete follows once that is accepted") {
                val device = device()
                device.createList()
                val _ = device.whileSending(meaning = null) { device.delete("list").shouldNotBeNull() }
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
            }

            test("while its creation is on its way and then refused, nobody is told, and the delete is sent to be sure") {
                val device = device()
                device.createList()
                val wave = device.whileSending(FailureMeaning.REFUSED) { device.delete("list").shouldNotBeNull() }
                wave shouldBe Wave(stillWaiting = 1)
                device.store.edits("ann", EditState.GIVEN_UP).shouldBeEmpty()
                device.outbox.repairs("ann").shouldBeEmpty()
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("the same goes if an earlier upsert was given up but may have landed") {
                val device = device()
                device.edit("upsert", item = "list", kind = EditKind.UPSERT)
                device.fail(FailureMeaning.UNREADABLE_ANSWER)
                device.createList()
                val _ = device.whileSending(FailureMeaning.REFUSED) { device.delete("list").shouldNotBeNull() }
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
            }

            test("while its creation is on its way and the answer can't be read, the delete is still sent") {
                val device = device()
                device.createList()
                val _ = device.whileSending(FailureMeaning.UNREADABLE_ANSWER) { device.delete("list").shouldNotBeNull() }
                device.queued() shouldBe ["\"delete list\""]
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
            }

            test("made again after a refused delete, the server still hears of the next delete") {
                val device = device()
                device.delete("list").shouldNotBeNull()
                device.fail(FailureMeaning.REFUSED)
                device.createList()
                device.delete("list").shouldNotBeNull()
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("the same goes if it is deleted while its new creation is on its way and then refused") {
                val device = device()
                device.delete("list").shouldNotBeNull()
                device.fail(FailureMeaning.REFUSED)
                device.createList()
                val _ = device.whileSending(FailureMeaning.REFUSED) { device.delete("list").shouldNotBeNull() }
                device.sendAll()
                device.sent shouldBe ["\"list\"", "\"delete list\""]
                device.queued().shouldBeEmpty()
            }

            test("newWork ticks when a refused creation lets the delete behind it go") {
                val device = device()
                device.createList()
                device.fail(FailureMeaning.NO_ANSWER)
                device.delete("list").shouldNotBeNull()
                val before = device.outbox.newWork.value
                device.fail(FailureMeaning.REFUSED)
                device.outbox.newWork.value shouldBe before + 1
                device.sendAll()
                device.sent shouldBe ["\"delete list\""]
            }

            test("deleted, made again and deleted again leaves the first delete") {
                val device = device()
                device.delete("list").shouldNotBeNull()
                device.createList()
                device.delete("list") shouldBe null
                device.queued() shouldBe ["\"delete list\""]
            }
        }

        context("taking an edit back") {
            test("one that never reached the server is gone, with what waited for it, and the device is put right") {
                val device = device()
                val listId = device.createList()
                device.addEntry()
                device.fail(FailureMeaning.NOT_DELIVERED)
                val undone = CompletableDeferred<Unit>()
                device.outbox.takeBack(listId) { undone.complete(Unit) } shouldBe TakeBack.TAKEN_BACK
                undone.isCompleted shouldBe true
                device.queued().shouldBeEmpty()
                device.outbox
                    .repairs("ann")
                    .map { it.item }
                    .toSet() shouldBe setOf(list, ItemRef("notes", "entry"))
            }

            test("one the server refused can be taken back") {
                val device = device()
                val id = device.edit("hello")
                device.fail(FailureMeaning.REFUSED)
                val undone = CompletableDeferred<Unit>()
                device.outbox.takeBack(id) { undone.complete(Unit) } shouldBe TakeBack.TAKEN_BACK
                undone.isCompleted shouldBe true
                device.queued().shouldBeEmpty()
                device.outbox.takeBack(id) { error("must not run") } shouldBe TakeBack.NOT_QUEUED
            }

            test("one that may have landed stays, and the device is left alone") {
                val device = device()
                val id = device.edit("hello")
                device.fail(FailureMeaning.NO_ANSWER)
                device.outbox.takeBack(id) { error("must not run") } shouldBe TakeBack.MAY_HAVE_LANDED
                device.queued() shouldBe ["\"hello\""]
            }

            test("one that is on its way stays too") {
                val device = device()
                val id = device.edit("hello")
                val _ =
                    device.whileSending(meaning = null) {
                        device.outbox.takeBack(id) { error("must not run") } shouldBe TakeBack.MAY_HAVE_LANDED
                    }
                device.outbox.takeBack(id) { error("must not run") } shouldBe TakeBack.NOT_QUEUED
            }

            test("if putting the device right fails, the edit stays") {
                val device = device()
                val id = device.edit("hello")
                shouldThrow<IllegalStateException> { device.outbox.takeBack(id) { error("disk full") } }
                device.queued() shouldBe ["\"hello\""]
            }
        }
    })
