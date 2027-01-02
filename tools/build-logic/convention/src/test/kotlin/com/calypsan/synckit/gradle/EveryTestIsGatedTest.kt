package com.calypsan.synckit.gradle

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Every test source set on disk is run by the shared gate, and CI runs that gate.
 *
 * A suite that nothing runs is worse than no suite, because it reads like coverage. The map from a source set to the
 * task that runs it is written out in [RUNNERS] on purpose: a source set nobody thought about fails here by name.
 */
class EveryTestIsGatedTest {
    private val repoRoot = File(requireNotNull(System.getProperty("synckit.repo.root")))
    private val rootBuildScript = repoRoot.resolve("build.gradle.kts").readText()
    private val ciWorkflow = repoRoot.resolve(".github/workflows/ci.yml").readText()

    @Test
    fun `CI runs the whole gate rather than its own list of tasks`() {
        val gradleRuns = ciWorkflow.lines().filter { "./gradlew" in it }.map { it.trim() }
        assertEquals(
            listOf("run: ./gradlew verifyLinux --continue", "run: ./gradlew verifyIos --continue"),
            gradleRuns,
        )
    }

    @Test
    fun `every test source set is run by a task in the gate`() {
        val gate = rootBuildScript.substringAfter("val everyHostChecks")
        val ungated =
            testSourceSets().mapNotNull { path ->
                val task = RUNNERS[path] ?: return@mapNotNull "$path is not in RUNNERS, so nothing claims to run it"
                if (""""$task"""" in gate) null else "$path is mapped to $task, which the gate does not run"
            }
        assertEquals(emptyList(), ungated)
    }

    @Test
    fun `RUNNERS names no source set that has been deleted`() {
        val onDisk = testSourceSets()
        assertTrue(onDisk.isNotEmpty(), "found no test source sets under $repoRoot")
        assertEquals(emptyList(), RUNNERS.keys.filterNot { it in onDisk })
    }

    private fun testSourceSets(): List<String> =
        repoRoot
            .walkTopDown()
            .onEnter { it == repoRoot || (it.name != "build" && it.name != "node_modules" && !it.name.startsWith(".")) }
            .filter { it.isDirectory && it.parentFile.name == "src" && it.name.contains("test", ignoreCase = true) }
            .filter { dir -> dir.walkTopDown().any { it.extension == "kt" } }
            .map { it.relativeTo(repoRoot).invariantSeparatorsPath }
            .sorted()
            .toList()

    private companion object {
        val RUNNERS =
            mapOf(
                "client/src/commonTest" to ":client:jvmTest",
                "client-testing/src/commonTest" to ":client-testing:jvmTest",
                "contract/src/commonTest" to ":contract:jvmTest",
                "contract/src/jvmTest" to ":contract:jvmTest",
                "outbox/src/commonTest" to ":outbox:jvmTest",
                "room-sample/src/commonTest" to ":room-sample:jvmTest",
                "room-sample/src/jvmTest" to ":room-sample:jvmTest",
                "server/src/commonTest" to ":server:jvmTest",
                "sqldelight-sample/src/commonTest" to ":sqldelight-sample:jvmTest",
                "sqldelight-sample/src/jvmTest" to ":sqldelight-sample:jvmTest",
                "sqldelight-sample/src/linuxTest" to ":sqldelight-sample:linuxX64Test",
                "outbox-testing/src/commonTest" to ":outbox-testing:jvmTest",
                "tools/build-logic/convention/src/test" to ":convention:test",
            )
    }
}
