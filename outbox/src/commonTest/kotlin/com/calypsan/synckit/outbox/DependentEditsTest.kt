package com.calypsan.synckit.outbox

import com.calypsan.synckit.contract.FailureMeaning
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldContainExactlyInAnyOrder
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.flow.first
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.seconds

private val list = ItemRef("notes", "list")
private val entry = ItemRef("notes", "entry")

private suspend fun Device.createList() = edit("list", item = "list", kind = EditKind.CREATE)

private suspend fun Device.createEntry() = edit("entry", item = "entry", kind = EditKind.CREATE, needs = [list])

private suspend fun Device.refuse(text: String) {
    answer = { edit -> if (edit.payload == "\"$text\"") failing(FailureMeaning.REFUSED) else accepted }
    val _ = outbox.sendWave()
    answer = { accepted }
}

private suspend fun Device.idsIn(state: EditState) = store.edits("ann", state).map { it.id }

class DependentEditsTest :
    FunSpec({
        context("waiting for what an edit needs") {
            test("it is not sent before the item it needs is there, and other items don't wait") {
                val device = device()
                device.createList()
                device.now += 1.seconds
                device.createEntry()
                device.edit("elsewhere", item = "other")
                device.answer = { edit ->
                    if (edit.item == list) failing(FailureMeaning.SERVER_TROUBLE) else accepted
                }
                device.outbox.sendWave() shouldBe
                    Wave(sent = [ItemRef("notes", "other")], troubled = 1, stillWaiting = 2, retryIn = 2.seconds)
                device.sent shouldBe ["\"list\"", "\"elsewhere\""]
            }

            test("it goes in the same wave once the item is accepted") {
                val device = device()
                device.createList()
                device.now += 1.seconds
                device.createEntry()
                device.outbox.sendWave() shouldBe Wave(sent = [list, entry])
            }

            test("it goes at once when nothing creates the item it needs") {
                val device = device()
                device.edit("about the list", item = "list")
                device.createEntry()
                device.stored(device.idsIn(EditState.WAITING).last()).waitsFor shouldBe []
            }

            test("making it is reason to try the item it needs at once") {
                val device = device()
                device.createList()
                device.haveTrouble(1)
                device.now -= 1.seconds
                device.answer = { accepted }
                device.createEntry()
                val _ = device.outbox.sendWave()
                device.outbox.isWaiting(list) shouldBe false
            }
        }

        context("when creating the item is given up") {
            test("everything that waits for it is set aside, through any number of steps, and stays on the device") {
                val device = device()
                val listId = device.createList()
                val listUpdate = device.edit("rename", item = "list")
                val entryId = device.createEntry()
                val entryUpdate = device.edit("change", item = "entry")
                device.edit("elsewhere", item = "other")
                device.refuse("list")
                device.idsIn(EditState.GIVEN_UP) shouldBe [listId]
                device.outbox
                    .setAside()
                    .first()
                    .map { it.id } shouldContainExactlyInAnyOrder
                    [listUpdate, entryId, entryUpdate]
                device.outbox.repairs().map { it.item } shouldContainExactlyInAnyOrder
                    [list, ItemRef("notes", "other")]
                device.outbox.isWaiting(entry) shouldBe true
                device.sent shouldBe ["\"list\"", "\"elsewhere\""]
            }

            test("what is made afterwards is set aside at once") {
                val device = device()
                device.createList()
                device.refuse("list")
                val entryId = device.createEntry()
                val entryUpdate = device.edit("change", item = "entry")
                device.idsIn(EditState.SET_ASIDE) shouldContainExactlyInAnyOrder [entryId, entryUpdate]
            }

            test("a newer edit doesn't overtake one of its item that is set aside") {
                val device = device()
                val listId = device.createList()
                device.edit("older", item = "other", needs = [list])
                device.refuse("list")
                device.edit("newer", item = "other")
                device.outbox.sendWave() shouldBe Wave(stillWaiting = 1)
                device.sent.clear()
                device.outbox.retry(listId)
                while (device.outbox.sendWave().stillWaiting > 0) Unit
                device.sent shouldBe ["\"list\"", "\"older\"", "\"newer\""]
            }

            test("a newer edit goes once the one set aside before it is let go of") {
                val device = device()
                val listId = device.createList()
                device.edit("older", item = "other", needs = [list])
                val newer = device.edit("newer", item = "other")
                device.refuse("list")
                device.outbox.dismiss(listId)
                device.idsIn(EditState.WAITING) shouldBe [newer]
                device.outbox.sendWave().sent shouldBe [ItemRef("notes", "other")]
            }

            test("sending it again brings the others back, in order") {
                val device = device()
                val listId = device.createList()
                device.now += 1.seconds
                device.createEntry()
                device.now += 1.seconds
                device.edit("change", item = "entry")
                device.refuse("list")
                device.sent.clear()
                device.outbox.retry(listId)
                while (device.outbox.sendWave().stillWaiting > 0) Unit
                device.sent shouldBe ["\"list\"", "\"entry\"", "\"change\""]
                device.idsIn(EditState.SET_ASIDE) shouldBe []
            }

            test("an edit that needs two given-up items stays aside until both are sent again") {
                val device = device()
                val one = device.edit("one", item = "one", kind = EditKind.CREATE)
                val two = device.edit("two", item = "two", kind = EditKind.CREATE)
                val both =
                    device.edit("both", item = "both", needs = [ItemRef("notes", "one"), ItemRef("notes", "two")])
                device.answer = { failing(FailureMeaning.REFUSED) }
                val _ = device.outbox.sendWave()
                device.outbox.retry(one)
                device.stored(both).state shouldBe EditState.SET_ASIDE
                device.outbox.retry(two)
                device.stored(both).state shouldBe EditState.WAITING
            }

            test("letting it go lets the others go too, and owes each a repair") {
                val device = device()
                val listId = device.createList()
                device.createEntry()
                device.edit("change", item = "entry")
                val other = device.edit("elsewhere", item = "other")
                device.outbox.dismiss(listId)
                device.idsIn(EditState.WAITING) shouldBe [other]
                device.outbox.repairs().map { it.item } shouldContainExactlyInAnyOrder [list, entry]
            }

            test("it is kept past 30 days while something recent was set aside with it") {
                val device = device()
                val listId = device.createList()
                device.refuse("list")
                device.now += 20.days
                val entryId = device.createEntry()
                device.now += 20.days
                val _ = device.outbox.sendWave()
                device.stored(listId).state shouldBe EditState.GIVEN_UP
                device.now += 11.days
                device.outbox.repairs().map { it.item } shouldBe [list]
                val before = device.outbox.newRepairs.value
                val _ = device.outbox.sendWave()
                device.outbox.repairs().map { it.item } shouldContainExactlyInAnyOrder [list, entry]
                device.outbox.newRepairs.value shouldBe before + 1
                device.store.find(listId) shouldBe null
                device.store.find(entryId) shouldBe null
            }
        }

        context("replacing a queued creation") {
            test("what waited for the old one waits for the new one") {
                val device = device()
                device.createList()
                val entryId = device.createEntry()
                val new = device.edit("list 2", item = "list", kind = EditKind.CREATE, replacesQueued = true)
                device.stored(entryId).waitsFor shouldBe [new]
            }

            test("the new one goes first, ahead of edits made before it") {
                val device = device()
                device.createList()
                device.edit("rename", item = "list")
                device.createEntry()
                device.now += 1.seconds
                device.edit("list 2", item = "list", kind = EditKind.CREATE, replacesQueued = true)
                repeat(4) { val _ = device.outbox.sendWave() }
                device.sent.first() shouldBe "\"list 2\""
                device.sent shouldContainExactlyInAnyOrder ["\"list 2\"", "\"rename\"", "\"entry\""]
            }

            test("one from before a delete stays, so the item is there in the end") {
                val device = device()
                device.createList()
                device.edit("gone", item = "list", kind = EditKind.DELETE)
                device.edit("list 2", item = "list", kind = EditKind.CREATE, replacesQueued = true)
                repeat(4) { val _ = device.outbox.sendWave() }
                device.sent shouldBe ["\"list\"", "\"gone\"", "\"list 2\""]
            }

            test("replacing a given-up one brings back what was set aside with it") {
                val device = device()
                device.createList()
                val entryId = device.createEntry()
                device.refuse("list")
                device.edit("list 2", item = "list", kind = EditKind.CREATE, replacesQueued = true)
                device.stored(entryId).state shouldBe EditState.WAITING
            }

            test("two items that would need each other are refused, and nothing changes") {
                val device = device()
                val listId = device.createList()
                device.createEntry()
                shouldThrow<IllegalArgumentException> {
                    device.edit(
                        "list 2",
                        item = "list",
                        kind = EditKind.CREATE,
                        replacesQueued = true,
                        needs = [entry],
                    )
                }
                device.stored(listId).payload shouldBe "\"list\""
            }
        }
    })
