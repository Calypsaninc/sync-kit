package com.calypsan.synckit.architecture

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

private val FILE_SUPPRESS = Regex("""^\s*@file:Suppress""")

private val COROUTINE_SAFETY_SUPPRESS =
    Regex("""@Suppress\([^)]*"(SuspendFunSwallowedCancellation|InjectDispatcher|GlobalCoroutineUsage)"[^)]*\)""")

/** Production files allowed to overrule a coroutine-safety check, with how often. Each entry needs its reason beside it. */
private val REVIEWED_COROUTINE_SUPPRESSIONS: Map<String, Int> = emptyMap()

/** A comment pointing at a plan or spec code: `spec §3.2`, `Decision 11`, `Task 14`, `PR 3/6`. */
private val PLAN_CITATION = Regex("""(//|\*).*(spec §|§ ?\d|\bDecision \d+\b|\bTask \d+\b|\bPR \d+/\d+\b)""")

/** A `§` inside a public standard a reader can open, such as `RFC 1951 §3.2.7`. */
private val STANDARD_CITATION = Regex("""(?:RFC \d+|ISO/IEC [\d-]+|ISO [\d-]+|WCAG [\d.]+)[^§\n]{0,3}§ ?\d[\d.]*""")

private fun planCitations(source: String): List<String> =
    STANDARD_CITATION.replace(source, "").linesMatching(PLAN_CITATION)

/** What every source file owes the next reader, tests included. */
class SourceHygieneSpec :
    FunSpec({
        test("no file suppresses a check for the whole file") {
            // It would hide every later finding in the file, not only the one somebody looked at.
            scope("every Kotlin file", atLeast = 10) { true }
                .flatMap { it.codeLinesMatching(FILE_SUPPRESS) }
                .shouldBe([])
        }

        test("no file holds a raw NUL byte, which makes git treat it as binary and hides its diffs") {
            scope("every Kotlin file", atLeast = 10) { true }
                .filter { 0.toByte() in it.bytes }
                .map { it.path }
                .shouldBe([])
        }

        test("coroutine-safety checks are overruled only where that was reviewed") {
            // Equality both ways: an unreviewed suppression fails, and so does an entry the file no longer needs.
            scope("production code", atLeast = 8) { it.isProduction }
                .associate { it.path to COROUTINE_SAFETY_SUPPRESS.findAll(it.code).count() }
                .filterValues { it > 0 }
                .shouldBe(REVIEWED_COROUTINE_SUPPRESSIONS)
        }

        test("comments cite only what a reader can open, never a plan that lives elsewhere") {
            scope("production code", atLeast = 8) { it.isProduction }
                .flatMap { file -> planCitations(file.text).map { "${file.path}: $it" } }
                .shouldBe([])
        }

        test("the patterns catch planted violations and leave ordinary code alone") {
            ["""@file:Suppress("MagicNumber")""", """@Suppress("MagicNumber")"""]
                .sumOf { it.linesMatching(FILE_SUPPRESS).size } shouldBe 1
            val suppressions =
                """
                @Suppress("SuspendFunSwallowedCancellation")
                @Suppress("MagicNumber", "GlobalCoroutineUsage")
                @Suppress("MagicNumber")
                """.trimIndent()
            COROUTINE_SAFETY_SUPPRESS.findAll(suppressions).count() shouldBe 2
            planCitations("// catches up first (spec §3.2)\n// see Task 14").size shouldBe 2
            planCitations("// Stored blocks, RFC 1951 §3.2.7.\n// Retries 3 times").size shouldBe 0
        }
    })
