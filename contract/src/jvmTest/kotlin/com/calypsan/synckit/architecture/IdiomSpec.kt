package com.calypsan.synckit.architecture

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

/**
 * One way to write each everyday thing, so nobody has to wonder whether a difference means something.
 *
 * Kotlin 2.5's own forms are the canonical ones: explicit backing fields, collection literals and `ifOrNull`.
 */
class IdiomSpec :
    FunSpec({
        val production by lazy { scope("production code", atLeast = 8) { it.isProduction } }

        test("mutable state is exposed through an explicit backing field, not an underscore twin") {
            production.flatMap { it.codeLinesMatching(UNDERSCORE_TWIN) }.shouldBe([])
        }

        test("no class declares a companion block, whose contents Konsist cannot see") {
            production.flatMap { it.codeLinesMatching(COMPANION_BLOCK) }.shouldBe([])
        }

        test("a list is written as a literal") {
            production.flatMap { file -> listCallLines(file.text).map { "${file.path}: $it" } }.shouldBe([])
        }

        test("a block that may yield null is written with ifOrNull") {
            production.flatMap { file -> elseNullBlocks(file.text).map { "${file.path}: $it" } }.shouldBe([])
        }

        test("the patterns catch planted violations and leave ordinary code alone") {
            """
            private val _state = MutableStateFlow(0)
            private val _events = Channel<Event>()
            private var _count = 0
            val state: StateFlow<Int> = source.asStateFlow()
            private val eventsChannel = Channel<Event>()
            """.trimIndent().linesMatching(UNDERSCORE_TWIN).size shouldBe 4
            "companion {\ncompanion object {".linesMatching(COMPANION_BLOCK) shouldBe ["companion {"]
        }

        test("a list call is caught, and the forms a literal cannot replace are not") {
            val source =
                """
                val a = listOf(1, 2)
                val b = x ?: emptyList()
                val c = a + listOf(3)
                val d = listOf(*names)
                val e = listOf<Int>()
                // listOf(1)
                """.trimIndent()
            listCallLines(source) shouldBe ["val a = listOf(1, 2)", "val b = x ?: emptyList()"]
        }

        test("an else-null block is caught, and a one-line if is not") {
            val source =
                """
                val a =
                    if (one) {
                        first()
                    } else {
                        null
                    }
                val b = if (one) first() else null
                """.trimIndent()
            elseNullBlocks(source) shouldBe ["if (one) {"]
        }
    })

private val UNDERSCORE_TWIN =
    Regex(
        """private va[lr] _\w+.*= *(Mutable(State|Shared)Flow|Channel)\b|private var _\w+""" +
            """|\bval \w+\s*:\s*(State|Shared)?Flow<.*>\s*=\s*\w+\.as(State|Shared)Flow\(\)""",
    )

private val COMPANION_BLOCK = Regex("""^\s*companion\s*\{""")

private val LIST_CALL = Regex("""(?<![\w.:"])(?:listOf\((?!\s*\*)|emptyList\()""")

/** What comes before a call that is an operand of `+` or `-`, directly or as a branch of an `if`. */
private val OPERAND =
    Regex("""[+\-]=?\s*(?:if\s*\((?:[^{}\n])*\)\s*\{?\s*(?:\w+\([^{}]*\)\s*}?\s*else\s*\{?\s*)?)?$""")

/** Each line of [source] that calls `listOf` or `emptyList` where a literal would do, trimmed. */
private fun listCallLines(source: String): List<String> {
    val code = stripComments(source)
    return LIST_CALL
        .findAll(code)
        .filterNot { OPERAND.containsMatchIn(code.substring(0, it.range.first).takeLast(OPERAND_WINDOW)) }
        .map { call ->
            code.substring(0, call.range.first).substringAfterLast('\n').let { start ->
                (start + code.substring(call.range.first).substringBefore('\n')).trim()
            }
        }.toList()
}

/** Far enough back to see the start of an `if` whose second branch is the call. */
private const val OPERAND_WINDOW = 400

/** The line that opens each `if` block in [source] whose only other branch is `null`. */
private fun elseNullBlocks(source: String): List<String> {
    val lines = stripComments(source).lines()
    return lines.indices.mapNotNull { index ->
        val closing = lines[index]
        val indent = closing.takeWhile { it == ' ' }
        val endsInNull =
            closing == "$indent} else {" &&
                lines.getOrNull(index + 1)?.trim() == "null" &&
                lines.getOrNull(index + 2)?.startsWith("$indent}") == true
        if (!endsInNull) return@mapNotNull null
        val block = lines.subList(0, index).takeLastWhile { !it.opensAt(indent) }
        val opening = lines[index - block.size - 1]
        val body =
            (listOf(opening) + block)
                .dropWhile { !it.endsWith("{") }
                .getOrNull(1)
                ?.trim()
                .orEmpty()
        opening.trim().takeIf { "if (" in it && !it.startsWith("}") && !body.startsWith("{") }
    }
}

/** Whether this line starts something at [indent] or further out: code there, and not the `) {` ending a header. */
private fun String.opensAt(indent: String): Boolean =
    isNotBlank() && !startsWith("$indent ") && !trimStart().startsWith(")")
