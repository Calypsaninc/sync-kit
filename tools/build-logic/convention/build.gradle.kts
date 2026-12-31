plugins {
    `kotlin-dsl`
}

dependencies {
    // Plugins the precompiled convention scripts apply by id.
    implementation(libs.kotlin.gradlePlugin)
    implementation(libs.kotlin.serialization.gradlePlugin)
    implementation(libs.detekt.gradlePlugin)
    implementation(libs.ksp.gradlePlugin)
    implementation(libs.kotest.gradlePlugin)

    testImplementation(kotlin("test"))
    // Compiles a fixture with the real compiler args, so a flag Kotlin renames or drops is noticed.
    testImplementation(libs.kctfork.core)
}

kotlin {
    jvmToolchain(
        libs.versions.jdk
            .get()
            .toInt(),
    )
}

val repoRoot: File = rootDir.parentFile.parentFile
val expectedKotlinVersion: String =
    extensions
        .getByType<VersionCatalogsExtension>()
        .named("libs")
        .findVersion("kotlin")
        .get()
        .requiredVersion

// kctfork brings its own Kotlin compiler; hold it to ours, or the canary would test another compiler's flags.
dependencies {
    constraints {
        testImplementation("org.jetbrains.kotlin:kotlin-compiler-embeddable:$expectedKotlinVersion")
    }
}

/** Every source-set directory in the repository, so a new one re-runs the test that asks who runs it. */
abstract class SourceSetInventory : ValueSource<String, SourceSetInventory.Params> {
    interface Params : ValueSourceParameters {
        val repoRoot: DirectoryProperty
    }

    override fun obtain(): String {
        val root = parameters.repoRoot.get().asFile
        return root
            .walkTopDown()
            .onEnter { it == root || (it.name != "build" && it.name != "node_modules" && !it.name.startsWith(".")) }
            .filter { it.isDirectory && it.parentFile.name == "src" }
            .map { it.relativeTo(root).invariantSeparatorsPath }
            .sorted()
            .joinToString(",")
    }
}

val sourceSetInventory: Provider<String> =
    providers.of(SourceSetInventory::class) {
        parameters.repoRoot.set(layout.projectDirectory.dir(repoRoot.absolutePath))
    }

tasks.withType<Test>().configureEach {
    inputs.property("sourceSetInventory", sourceSetInventory)
    systemProperty("synckit.expected.kotlin.version", expectedKotlinVersion)
    systemProperty("synckit.repo.root", repoRoot.absolutePath)
    // The gating tests read these; undeclared, a cached pass would outlive the file it checked.
    inputs
        .files(repoRoot.resolve(".github/workflows/ci.yml"), repoRoot.resolve("build.gradle.kts"))
        .withPropertyName("gateDefinitions")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}
