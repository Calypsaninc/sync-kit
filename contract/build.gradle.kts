import com.calypsan.synckit.gradle.failBelowDiscoveredTestCount
import org.jetbrains.kotlin.konan.target.HostManager

plugins {
    id("synckit.kmp.library")
}

kotlin {
    // Android apps use the JVM artifact.
    jvm()
    iosArm64()
    iosSimulatorArm64()
    tvosArm64()
    tvosSimulatorArm64()
    linuxX64()
    linuxArm64()
    js { browser() }

    sourceSets {
        commonMain.dependencies {
            // `api`: callers pass and receive serializers from the library's own types.
            api(libs.kotlinx.serialization.json)
            implementation(libs.kotlincrypto.sha2)
        }
        jvmTest.dependencies {
            implementation(libs.konsist)
        }
    }
}

// The architecture specs read every module's sources straight from disk, which Gradle cannot see. Undeclared, a change in
// another module would leave this task up to date and the rules would repeat their last verdict.
tasks.named<Test>("jvmTest") {
    inputs
        .files(
            rootProject.allprojects
                .map { it.projectDir.resolve("src") }
                .filter { it.isDirectory }
                .map { fileTree(it) { include("**/*.kt") } },
        ).withPropertyName("architectureSources")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

// Collapse guards: an unfiltered lane that runs fewer tests than its floor fails the build instead of passing green.
// Floors sit at the honest count and are raised deliberately as the library grows.
val architectureSpecs =
    fileTree("src/jvmTest/kotlin") { include("**/*Spec.kt") }.map {
        it
            .relativeTo(file("src/jvmTest/kotlin"))
            .invariantSeparatorsPath
            .removeSuffix(".kt")
            .replace('/', '.')
    }
val equalitySpec = "com.calypsan.synckit.contract.ShouldBeIsEqualsSpec"
failBelowDiscoveredTestCount("jvmTest", floor = 71, anchorSpecs = architectureSpecs + equalitySpec)
// A native lane runs only on its own host; elsewhere it is skipped, so its floor is too.
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 42, anchorSpecs = listOf(equalitySpec))
}
if (HostManager.hostIsMac) {
    failBelowDiscoveredTestCount("iosSimulatorArm64Test", floor = 42, anchorSpecs = listOf(equalitySpec))
}
