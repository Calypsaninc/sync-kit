package com.calypsan.synckit.contract

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.builtins.MapSerializer
import kotlinx.serialization.builtins.serializer
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * What an access change touched: ids, grouped by a kind the app names, such as `"bookIds"`.
 *
 * It says what changed, never who can see it now. Each device fetches these ids as the person signed in: what comes back
 * is theirs to see, and what doesn't is removed. One message can then go to everyone affected.
 */
@Serializable(with = AccessScopeSerializer::class)
data class AccessScope(
    val idsByKind: Map<String, List<String>>,
)

/** Skips a field that isn't a list of ids, so one added later doesn't cost a device the rest of the change. */
internal object AccessScopeSerializer : KSerializer<AccessScope> {
    private val ids = MapSerializer(String.serializer(), ListSerializer(String.serializer()))
    override val descriptor: SerialDescriptor = SerialDescriptor("AccessScope", ids.descriptor)

    override fun serialize(
        encoder: Encoder,
        value: AccessScope,
    ) = encoder.encodeSerializableValue(ids, value.idsByKind)

    override fun deserialize(decoder: Decoder): AccessScope {
        val body = (decoder as? JsonDecoder)?.decodeJsonElement() as? JsonObject
        if (body == null) throw SerializationException("An access scope is a JSON object")
        return AccessScope(
            buildMap {
                for ([kind, value] in body) idsIn(value)?.let { put(kind, it) }
            },
        )
    }

    private fun idsIn(value: JsonElement): List<String>? {
        val items = value as? JsonArray ?: return null
        return items.map { (it as? JsonPrimitive)?.takeIf(JsonPrimitive::isString)?.content ?: return null }
    }
}
