package com.calypsan.synckit.architecture

import com.lemonappdev.konsist.api.Konsist
import io.kotest.assertions.withClue
import io.kotest.matchers.ints.shouldBeGreaterThanOrEqual
import java.io.File

/**
 * Every Gradle module the architecture rules police. `SourcesSpec` asserts that a walk of the disk finds exactly these,
 * so a module that appears, moves or disappears fails by name instead of quietly falling out of scope.
 */
internal val EXPECTED_MODULES: List<String> =
    [
        "client",
        "client-room",
        "client-testing",
        "contract",
        "outbox",
        "outbox-room",
        "outbox-testing",
        "room-sample",
        "server",
        "server-sqldelight",
        "server-testing",
        "sqldelight-sample",
    ]

/** Source sets compiled for more than the JVM, where a JVM-only API cannot be used. */
private val SHARED_SOURCE_SETS =
    setOf("commonMain", "iosMain", "appleMain", "nativeMain", "linuxMain", "jsMain")

/** One Kotlin source file: its path from the repository root and its raw bytes. */
internal class SourceFile(
    val path: String,
    val bytes: ByteArray,
) {
    val text: String get() = bytes.toString(Charsets.UTF_8)

    /** The text without comments, which is what a rule about code should read. */
    val code: String by lazy { stripComments(text) }

    val sourceSet: String get() = path.substringAfter("/src/").substringBefore('/')

    val isProduction: Boolean get() = !sourceSet.contains("test", ignoreCase = true)

    val isShared: Boolean get() = sourceSet in SHARED_SOURCE_SETS

    val imports: List<String>
        get() =
            text.lines().filter { it.startsWith("import ") }.map {
                it.removePrefix("import ").substringBefore(" as ")
            }
}

/** Directories holding a `src` under [root], at the root or one level inside a grouping directory such as `app/`. */
internal fun discoverModules(root: File): List<String> =
    root.visibleDirectories().flatMap { candidate ->
        if (candidate.resolve("src").isDirectory) {
            [candidate.name]
        } else {
            candidate
                .visibleDirectories()
                .filter { it.resolve("src").isDirectory }
                .map { "${candidate.name}/${it.name}" }
        }
    }

private fun File.visibleDirectories(): List<File> =
    listFiles { entry -> entry.isDirectory && !entry.name.startsWith(".") && entry.name != "build" }
        .orEmpty()
        .sortedBy { it.name }

/** Every Kotlin file of every module, read once and shared by all the rules. */
internal val allSources: List<SourceFile> by lazy {
    val root = File(Konsist.projectRootPath)
    discoverModules(root).flatMap { module ->
        root
            .resolve(module)
            .resolve("src")
            .walkTopDown()
            .filter { it.isFile && it.extension == "kt" }
            .map { SourceFile(it.relativeTo(root).invariantSeparatorsPath, it.readBytes()) }
            .toList()
    }
}

/**
 * [sources] narrowed to what a rule polices, or a failure when that is suspiciously few: a rule whose scope came back
 * empty would pass while checking nothing. [atLeast] sits well below the honest count, so a deletion never trips it.
 */
internal fun scope(
    what: String,
    atLeast: Int,
    sources: List<SourceFile> = allSources,
    predicate: (SourceFile) -> Boolean,
): List<SourceFile> {
    val found = sources.filter(predicate)
    withClue("The rule's scope collapsed: $what") { found.size shouldBeGreaterThanOrEqual atLeast }
    return found
}

/** Each line of this file's code that [pattern] matches, as `path: line`. */
internal fun SourceFile.codeLinesMatching(pattern: Regex): List<String> =
    code.linesMatching(pattern).map { "$path: $it" }

internal fun String.linesMatching(pattern: Regex): List<String> =
    lines().filter { pattern.containsMatchIn(it) }.map { it.trim() }
