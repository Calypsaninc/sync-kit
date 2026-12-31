package com.calypsan.synckit.architecture

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

private val OUTSIDE_THE_CONTRACT =
    [
        "android.",
        "androidx.",
        "platform.",
        "kotlinx.browser.",
        "org.w3c.",
        "io.ktor.",
        "app.cash.sqldelight.",
    ]

private val JVM_ONLY = ["java.", "javax."]

private val RAW_IO_DISPATCHER = Regex("""\bDispatchers\.IO\b""")

private val AMBIENT_INPUT =
    Regex("""\b(Clock\.System|TimeSource\.Monotonic|Uuid\.random|Random\.(Default|next\w+))\b""")

private fun List<String>.startingWithAny(prefixes: List<String>): List<String> =
    filter { name -> prefixes.any { name.startsWith(it) } }

/** What may depend on what. */
class LayeringSpec :
    FunSpec({
        test("the contract imports no platform, database, network or UI package") {
            scope("the contract's shared code", atLeast = 1) { it.path.startsWith("contract/src/commonMain/") }
                .flatMap { file ->
                    file.imports.startingWithAny(OUTSIDE_THE_CONTRACT + JVM_ONLY).map { "${file.path}: $it" }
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

        test("the contract takes time, ids and randomness as arguments, never from the surroundings") {
            scope("the contract's production code", atLeast = 1) { it.path.startsWith("contract/") && it.isProduction }
                .flatMap { it.codeLinesMatching(AMBIENT_INPUT) }
                .shouldBe([])
        }

        test("the patterns catch planted violations and leave ordinary code alone") {
            ["java.util.UUID", "kotlin.uuid.Uuid", "io.ktor.http.Url"]
                .startingWithAny(OUTSIDE_THE_CONTRACT + JVM_ONLY)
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
