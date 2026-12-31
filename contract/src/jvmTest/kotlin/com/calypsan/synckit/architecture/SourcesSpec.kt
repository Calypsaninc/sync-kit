package com.calypsan.synckit.architecture

import com.lemonappdev.konsist.api.Konsist
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.io.File
import java.nio.file.Files

/** Guards what the other rules look at: a walk that finds too little would leave them all green over nothing. */
class SourcesSpec :
    FunSpec({
        test("modules are found at the root and one level down, skipping hidden and build directories") {
            val root = Files.createTempDirectory("modules").toFile()
            [
                "core/src",
                "app/sharedUI/src",
                "build/generated/src",
                "app/build/generated/src",
                ".worktrees/branch/core/src",
            ].forEach { File(root, it).mkdirs() shouldBe true }

            discoverModules(root) shouldBe ["app/sharedUI", "core"]
        }

        test("the modules on disk are exactly the expected ones") {
            discoverModules(File(Konsist.projectRootPath)) shouldBe EXPECTED_MODULES
        }

        test("every module contributes sources") {
            allSources.map { it.path.substringBefore("/src/") }.distinct() shouldBe EXPECTED_MODULES
        }

        test("a scope that collapses fails instead of passing") {
            shouldThrow<AssertionError> { scope("nothing matches", atLeast = 1) { false } }
        }
    })
