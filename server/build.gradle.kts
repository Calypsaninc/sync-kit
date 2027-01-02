import com.calypsan.synckit.gradle.failBelowDiscoveredTestCount
import org.jetbrains.kotlin.konan.target.HostManager

plugins {
    id("synckit.kmp.library")
}

kotlin {
    // Where servers run: the JVM for development, Linux to ship.
    jvm()
    linuxX64()
    linuxArm64()

    sourceSets {
        commonMain.dependencies {
            // `api`: callers pass and receive the contract's types.
            api(projects.contract)
            implementation(libs.kotlinx.coroutines.core)
        }
    }
}

// Collapse guards: see the contract module's build script.
val anchors =
    listOf(
        "com.calypsan.synckit.server.SyncAnswersTest",
        "com.calypsan.synckit.server.SyncEditsTest",
        "com.calypsan.synckit.server.LiveUpdatesTest",
        "com.calypsan.synckit.server.ForgettingTest",
    )
failBelowDiscoveredTestCount("jvmTest", floor = 57, anchorSpecs = anchors)
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 57, anchorSpecs = anchors)
}
