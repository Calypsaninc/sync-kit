package com.calypsan.synckit.contract

import kotlinx.serialization.json.Json

/** The settings an app is expected to read and write these types with: unknown fields and enum values are tolerated. */
internal val wireJson: Json =
    Json {
        ignoreUnknownKeys = true
        isLenient = true
        coerceInputValues = true
    }
