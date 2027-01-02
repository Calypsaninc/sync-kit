@file:OptIn(ExperimentalObjCRefinement::class)

package com.calypsan.synckit.contract

import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlin.experimental.ExperimentalObjCRefinement
import kotlin.native.HiddenFromObjC

/**
 * Per-domain row-set fingerprint. Computed identically
 * on both server and client over `(id, revision)` pairs of every
 * row in the domain with `revision <= cursor`. Deleted rows don't count: a device doesn't keep them.
 *
 * Algorithm: sort rows lexicographically by `id`, concatenate as `<id>|<revision>\n` per row,
 * SHA-256 the resulting bytes, format as `"sha256:<lowercase-hex>"`. Empty domain → `count = 0`,
 * `hash = ""`.
 *
 * Used by clients to detect drift cheaply — match `(count, hash)` between local and server;
 * mismatch triggers a full domain re-pull from the beginning.
 */
@HiddenFromObjC
@Serializable
data class DomainDigest(
    @SerialName("cursor")
    val cursor: Long,
    val count: Int,
    val hash: String,
)
