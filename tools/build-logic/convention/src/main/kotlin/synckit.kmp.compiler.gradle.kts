import com.calypsan.synckit.gradle.SYNCKIT_FREE_COMPILER_ARGS
import com.calypsan.synckit.gradle.SYNCKIT_MAIN_ONLY_COMPILER_ARGS
import com.calypsan.synckit.gradle.SYNCKIT_TEST_ONLY_COMPILER_ARGS
import org.jetbrains.kotlin.gradle.ExperimentalKotlinGradlePluginApi
import org.jetbrains.kotlin.gradle.dsl.ReturnValueCheckerMode
import org.jetbrains.kotlin.gradle.plugin.getKotlinPluginVersion
import org.jetbrains.kotlin.gradle.tasks.KotlinCompilationTask

/*
 * How every multiplatform module compiles: the FREE args on every compilation, the MAIN_ONLY args on
 * production compilations, the TEST_ONLY args on tests, the return-value checker, and no warnings. Applied by synckit.kmp.library.
 */
plugins {
    id("org.jetbrains.kotlin.multiplatform")
}

kotlin {
    // A warning is either fixed or the code says why it stands; none accumulate.
    compilerOptions {
        allWarningsAsErrors.set(true)
        // Unused variables, unreachable code and redundant syntax are "extra" warnings, off unless asked for.
        extraWarnings.set(true)
        // kotlin.time.Instant crosses the Swift Export boundary; without this opt-in the export fails.
        optIn.add("kotlin.time.ExperimentalTime")
    }

    // Tests drive time with kotlinx-coroutines-test, whose dispatchers are still experimental API.
    // Production code opts in where it uses an experimental API, so a reader sees it there.
    sourceSets.configureEach {
        // `ifOrNull`, `onTrue` and `onFalse` (Kotlin 2.5), used wherever they read better.
        languageSettings.optIn("kotlin.ExperimentalStdlibApi")
        if (name.endsWith("Test")) languageSettings.optIn("kotlinx.coroutines.ExperimentalCoroutinesApi")
    }

    // Production code treats every call's result as must-use; a value it means to drop says so with
    // `val _ =` or `@IgnorableReturnValue`. Tests stay on Check: Kotest's assertion DSL returns values
    // that a test reads for their side effect.
    @OptIn(ExperimentalKotlinGradlePluginApi::class)
    returnValueCheckerMode.set(ReturnValueCheckerMode.Full)

    @OptIn(ExperimentalKotlinGradlePluginApi::class)
    returnValueCheckerModeForTests.set(ReturnValueCheckerMode.Check)

    targets.configureEach {
        compilations.configureEach {
            // Test compile tasks (compileTestKotlin*, compile*UnitTestKotlin*, …) contain "Test";
            // anything else is a production (main) compilation that must use every result.
            val isMainCompilation = !compileKotlinTaskName.contains("Test", ignoreCase = true)
            compileTaskProvider.configure {
                compilerOptions {
                    freeCompilerArgs.addAll(SYNCKIT_FREE_COMPILER_ARGS)
                    freeCompilerArgs.addAll(
                        if (isMainCompilation) SYNCKIT_MAIN_ONLY_COMPILER_ARGS else SYNCKIT_TEST_ONLY_COMPILER_ARGS,
                    )
                }
            }
        }
    }
}

// kotlin-test follows the compiler, whatever older version a library brings in.
val kotlinVersion = getKotlinPluginVersion()
configurations.configureEach {
    resolutionStrategy.eachDependency {
        if (requested.group == "org.jetbrains.kotlin" && requested.name.startsWith("kotlin-test")) {
            useVersion(kotlinVersion)
            because("kotlin-test must match the Kotlin compiler's ABI")
        }
    }
}

// Swift Export compiles bridge code it generates from our dependencies' APIs (kotlinx-coroutines,
// Ktor, kotlinx-datetime), and that code warns on things only the generator can change. That one
// compilation keeps warnings as warnings; everything we write stays strict.
tasks
    .withType<KotlinCompilationTask<*>>()
    .matching { it.name.startsWith("compileSwiftExportMain") }
    .configureEach { compilerOptions.allWarningsAsErrors.set(false) }
