plugins {
    // Declared once at the root so each plugin is loaded into one classloader, not one per subproject.
    alias(libs.plugins.kotlinMultiplatform) apply false
    alias(libs.plugins.sqldelight) apply false

    alias(libs.plugins.detekt)
}

// Every Kotlin source directory in the tree, discovered rather than listed, so a new module or source set is
// linted the day it appears. The walk PRUNES build/, node_modules/ and hidden directories instead of filtering
// them afterwards, so it never races the transient files tests create under build/.
val isWalkedDirectory: (File) -> Boolean = { it.name != "build" && !it.name.startsWith(".") }

val kotlinSourceDirs: List<File> =
    rootDir
        .walkTopDown()
        .onEnter(isWalkedDirectory)
        // tools/build-logic is an included build whose own detekt never runs from here, so its sources are held to the
        // same rules by being in this walk.
        .filter { it.isDirectory && it.name == "kotlin" && it.parentFile?.parentFile?.name == "src" }
        .toList()

// The root `detekt` is the untyped pass over every source directory (Apple source sets have no typed task); each module's own `detekt` is its type-resolved pass (the `synckit.detekt` convention).
detekt {
    buildUponDefaultConfig = true
    config.setFrom("$rootDir/tools/detekt/detekt.yml")
    parallel = true
    source.setFrom(kotlinSourceDirs)
}

tasks.named("detekt") {
    dependsOn(provider { subprojects.mapNotNull { it.tasks.findByName("detekt") } })
}

// ktlint runs directly rather than through Spotless, which cannot load ktlint 2 yet; ktlint 2 is what parses
// Kotlin 2.5's newest syntax.
val ktlint = configurations.dependencyScope("ktlint")
val ktlintClasspath =
    configurations.resolvable("ktlintClasspath") {
        extendsFrom(ktlint.get())
        // ktlint ships a self-contained (shaded) jar; take it, so its Kotlin compiler cannot clash with another.
        attributes { attribute(Bundling.BUNDLING_ATTRIBUTE, objects.named(Bundling.SHADOWED)) }
    }

dependencies {
    add(ktlint.name, libs.ktlint.cli)
}

// Build scripts sit beside `build/` directories, so they are handed over as a list of files: nothing left to walk, so
// nothing to race.
val gradleScripts: List<File> =
    rootDir
        .walkTopDown()
        .onEnter(isWalkedDirectory)
        .filter { it.isFile && it.name.endsWith(".gradle.kts") }
        .toList()

// A line-length finding is reported but never fails the task: detekt's
// MaxLineLength owns the limit. The rule itself must stay ENABLED (see .editorconfig): ktlint's wrapping
// rules read a disabled max-line-length as "no limit" and join lines at any length.
fun registerKtlint(
    name: String,
    summary: String,
    vararg flags: String,
) = tasks.register<JavaExec>(name) {
    group = "formatting"
    description = summary
    val targets = files(kotlinSourceDirs.map { fileTree(it) { include("**/*.kt") } }, gradleScripts)
    val root = rootDir
    val report = layout.buildDirectory.file("ktlint/$name.txt")
    inputs.files(targets)
    classpath = files(ktlintClasspath)
    mainClass.set("io.github.ktlint.core.Main")
    workingDir = root
    isIgnoreExitValue = true
    args(*flags, "--relative", "--patterns-from-stdin=", "--reporter=plain,output=${report.get().asFile}")
    // The file list goes in on stdin, NUL-delimited: thousands of paths are too many for a command line,
    // and ktlint 2.0.0 does not split on its documented newline default.
    doFirst {
        report
            .get()
            .asFile.parentFile
            .mkdirs()
        standardInput = targets.joinToString("\u0000") { it.relativeTo(root).path }.byteInputStream()
    }
    doLast {
        val exit = executionResult.get().exitValue
        val findings =
            report
                .get()
                .asFile
                .readLines()
                .filter { Regex("""^\S+:\d+:\d+: """).containsMatchIn(it) }
        val failing = findings.filterNot { it.endsWith("(standard:max-line-length)") }
        failing.forEach { logger.error(it) }
        check(failing.isEmpty()) { "ktlint found ${failing.size} problem(s); run ./gradlew ktlintFormat" }
        check(exit == 0 || findings.isNotEmpty()) { "ktlint exited $exit without a finding; see its output above" }
    }
}

registerKtlint("ktlintCheck", "Fails on any Kotlin source or build script that ktlint would change.")
registerKtlint("ktlintFormat", "Formats every Kotlin source and build script with ktlint.", "--format")

// One command per host, shared by developers and CI. These are the lanes every host runs.
val everyHostChecks =
    listOf(
        "ktlintCheck",
        "detekt",
        ":client:jvmTest",
        ":client-testing:jvmTest",
        ":contract:jvmTest",
        ":outbox:jvmTest",
        ":room-sample:jvmTest",
        ":outbox-testing:jvmTest",
        ":server:jvmTest",
        ":sqldelight-sample:jvmTest",
    )

val library =
    listOf(
        ":client",
        ":client-room",
        ":client-testing",
        ":contract",
        ":outbox",
        ":outbox-room",
        ":outbox-testing",
    )
val tested = listOf(":client", ":client-testing", ":contract", ":outbox", ":room-sample", ":outbox-testing")

// Built for the JVM and Linux only, where servers run.
val serverSide = listOf(":server", ":server-sqldelight", ":server-testing", ":sqldelight-sample")

// The JVM lane can pass on code that is not common. These targets compile on every host.
val everyHostCompiles =
    (library + ":room-sample").flatMap { listOf("$it:compileKotlinIosArm64", "$it:compileKotlinLinuxArm64") } +
        library.map { "$it:compileKotlinJs" } +
        serverSide.map { "$it:compileKotlinLinuxArm64" }

// tools/build-logic is an included build, so its suite is addressed through the composite-build API.
val buildLogicTests = listOf(gradle.includedBuild("build-logic").task(":convention:test"))

tasks.register("verifyLinux") {
    group = "verification"
    description = "Lint plus every test lane and build a Linux host can run, the Linux native lane included."
    dependsOn(everyHostChecks, everyHostCompiles, buildLogicTests)
    dependsOn(tested.map { "$it:linuxX64Test" })
    dependsOn(":server:linuxX64Test", ":sqldelight-sample:linuxX64Test")
}

tasks.register("verifyIos") {
    group = "verification"
    description = "Only what needs a Mac: the iOS test lane. CI runs this beside verifyLinux, which covers the rest."
    dependsOn(tested.map { "$it:iosSimulatorArm64Test" })
}

tasks.register("verifyMac") {
    group = "verification"
    description = "Lint plus every test lane and build a macOS host can run, the iOS lane included."
    dependsOn(everyHostChecks, everyHostCompiles, buildLogicTests)
    dependsOn("verifyIos")
}
