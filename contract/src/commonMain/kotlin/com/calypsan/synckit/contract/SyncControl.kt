package com.calypsan.synckit.contract

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonEncoder
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * A message on the live stream that isn't a change to a row. It travels as the body of a [SyncFrame.CONTROL] frame.
 *
 * The kit acts on its own few. Anything else is an [AppMessage], handed to the app untouched, so an app can add messages
 * of its own and an older app never fails on a newer one.
 */
@Serializable(with = SyncControlSerializer::class)
sealed interface SyncControl {
    /** The stream is alive. Also the first message on every stream, so a device knows at once that it is connected. */
    data object Heartbeat : SyncControl

    /** The device has been away longer than the live stream remembers. It has to catch up by revision instead. */
    @Serializable
    data class CursorStale(
        val lastKnownRevision: Long,
    ) : SyncControl

    /**
     * What this person may see has changed, though the rows themselves have not. With a [scope], only those ids need
     * checking; without one, everything whose access can change does.
     */
    @Serializable
    data class AccessChanged(
        val scope: AccessScope? = null,
    ) : SyncControl

    /** Many rows changed at once without being sent on the live stream. The device compares fingerprints to find them. */
    data object DataChanged : SyncControl

    /** A message of the app's own, or one newer than this version of the kit. [body] is all of it except its [type]. */
    data class AppMessage(
        val type: String,
        val body: JsonObject = JsonObject(emptyMap()),
    ) : SyncControl {
        init {
            require(type !in KIT_TYPES) { "$type is the kit's own message" }
            require(TYPE_KEY !in body) { "The type of an app message goes in `type`, not in its body" }
        }
    }

    companion object {
        /** The names an [AppMessage] can't use. */
        val KIT_TYPES: Set<String> = [HEARTBEAT, CURSOR_STALE, ACCESS_CHANGED, DATA_CHANGED]
    }
}

private const val TYPE_KEY = "type"

// Names on the wire: renaming one is a wire break.
private const val HEARTBEAT = "SyncControl.Heartbeat"
private const val CURSOR_STALE = "SyncControl.CursorStale"
private const val ACCESS_CHANGED = "SyncControl.AccessChanged"
private const val DATA_CHANGED = "SyncControl.LibraryDataChanged"

/** Written by hand because the generated one fails on a type it doesn't know, instead of keeping it. */
internal object SyncControlSerializer : KSerializer<SyncControl> {
    override val descriptor: SerialDescriptor = SerialDescriptor("SyncControl", JsonElement.serializer().descriptor)

    override fun serialize(
        encoder: Encoder,
        value: SyncControl,
    ) {
        val output = encoder as? JsonEncoder ?: throw SerializationException("A control message is always JSON")

        fun <T> bodyOf(
            serializer: KSerializer<T>,
            message: T,
        ): JsonElement = output.json.encodeToJsonElement(serializer, message)

        val [type, body] =
            when (value) {
                SyncControl.Heartbeat -> HEARTBEAT to JsonObject(emptyMap())
                SyncControl.DataChanged -> DATA_CHANGED to JsonObject(emptyMap())
                is SyncControl.CursorStale -> CURSOR_STALE to bodyOf(SyncControl.CursorStale.serializer(), value)
                is SyncControl.AccessChanged -> ACCESS_CHANGED to bodyOf(SyncControl.AccessChanged.serializer(), value)
                is SyncControl.AppMessage -> value.type to value.body
            }
        output.encodeJsonElement(JsonObject(mapOf(TYPE_KEY to JsonPrimitive(type)) + body as JsonObject))
    }

    override fun deserialize(decoder: Decoder): SyncControl {
        val input = decoder as? JsonDecoder ?: throw SerializationException("A control message is always JSON")
        val message =
            input.decodeJsonElement() as? JsonObject ?: throw SerializationException("A control message is an object")
        val type =
            (message[TYPE_KEY] as? JsonPrimitive)?.takeIf(JsonPrimitive::isString)?.content
                ?: throw SerializationException("A control message has no type")
        val body = JsonObject(message - TYPE_KEY)
        return when (type) {
            HEARTBEAT -> SyncControl.Heartbeat
            DATA_CHANGED -> SyncControl.DataChanged
            CURSOR_STALE -> input.json.decodeFromJsonElement(SyncControl.CursorStale.serializer(), body)
            ACCESS_CHANGED -> input.json.decodeFromJsonElement(SyncControl.AccessChanged.serializer(), body)
            else -> SyncControl.AppMessage(type, body)
        }
    }
}
