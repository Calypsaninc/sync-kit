package com.calypsan.synckit.architecture

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

private val NOT_FOR_SHARED_CODE =
    [
        "android.",
        "androidx.",
        "platform.",
        "kotlinx.browser.",
        "org.w3c.",
        "io.ktor.",
        "app.cash.sqldelight.",
    ]

/** The modules that are about a database. */
private val STORAGE_MODULES = ["client-room", "outbox-room", "room-sample", "server-sqldelight", "sqldelight-sample"]

private val JVM_ONLY = ["java.", "javax."]

private val RAW_IO_DISPATCHER = Regex("""\bDispatchers\.IO\b""")

private val AMBIENT_INPUT =
    Regex("""\b(Clock\.System|TimeSource\.Monotonic|Uuid\.random|Random\.(Default|next\w+))\b""")

private fun List<String>.startingWithAny(prefixes: List<String>): List<String> =
    filter { name -> prefixes.any { name.startsWith(it) } }

/** What may depend on what. */
class LayeringSpec :
    FunSpec({
        test("only a storage module imports a platform, database, network or UI package") {
            scope("shared production code", atLeast = 10) {
                it.sourceSet == "commonMain" && it.path.substringBefore("/src/") !in STORAGE_MODULES
            }.flatMap { file ->
                file.imports.startingWithAny(NOT_FOR_SHARED_CODE + JVM_ONLY).map { "${file.path}: $it" }
            }.shouldBe([])
        }

        test("shared code imports nothing that exists only on the JVM") {
            // commonMain resolves against the JVM standard library on the JVM lane, so the compiler alone does not catch it.
            scope("shared source sets", atLeast = 5) { it.isShared }
                .flatMap { file -> file.imports.startingWithAny(JVM_ONLY).map { "${file.path}: $it" } }
                .shouldBe([])
        }

        test("shared code does not name Dispatchers.IO, which common code cannot reach on iOS") {
            scope("shared source sets", atLeast = 5) { it.isShared }
                .flatMap { it.codeLinesMatching(RAW_IO_DISPATCHER) }
                .shouldBe([])
        }

        test("time, ids and randomness are taken as arguments, never from the surroundings") {
            scope("production code", atLeast = 10) { it.isProduction }
                .flatMap { it.codeLinesMatching(AMBIENT_INPUT) }
                .shouldBe([])
        }

        test("the patterns catch planted violations and leave ordinary code alone") {
            ["java.util.UUID", "kotlin.uuid.Uuid", "io.ktor.http.Url"]
                .startingWithAny(NOT_FOR_SHARED_CODE + JVM_ONLY)
                .shouldBe(["java.util.UUID", "io.ktor.http.Url"])
            "withContext(Dispatchers.IO) { }".linesMatching(RAW_IO_DISPATCHER).size shouldBe 1
            "withContext(ioDispatcher) { }".linesMatching(RAW_IO_DISPATCHER).size shouldBe 0
            """
            val now = Clock.System.now()
            val id = Uuid.random()
            val roll = Random.nextInt()
            val seeded = Random(seed).nextInt()
            val given = clock.now()
            """.trimIndent().linesMatching(AMBIENT_INPUT).size shouldBe 3
        }
    })
