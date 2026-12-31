@file:OptIn(ExperimentalObjCRefinement::class)

package com.calypsan.synckit.contract

import kotlinx.serialization.KSerializer
import kotlin.experimental.ExperimentalObjCRefinement
import kotlin.native.HiddenFromObjC

/**
 * Identity of one syncable domain: its wire [name] (the [SyncFrame.domain] value, the `domain`
 * a catch-up pull asks for, and the client's cursor key) and the [serializer] for its payload DTO.
 *
 * Read by BOTH sides — the server registers a repository under it and
 * the client declares its behaviour against it — so a domain's wire
 * name exists in exactly one place. An app declares its keys once,
 * in code both sides share.
 *
 * Not a data class: a key is declared once, and `copy()` would mint keys that
 * pair a name with the wrong serializer.
 */
@HiddenFromObjC
@Suppress("UseDataClass")
class SyncDomainKey<T : Any>(
    /** Wire name: [SyncFrame.domain] value, cursor key. */
    val name: String,
    /** Serializer for the domain's payload DTO. */
    val serializer: KSerializer<T>,
)
