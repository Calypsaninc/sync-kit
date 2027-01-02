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
        }
    }
}

// Collapse guards: see the contract module's build script.
val anchor = "com.calypsan.synckit.server.SyncAnswersTest"
failBelowDiscoveredTestCount("jvmTest", floor = 17, anchorSpecs = listOf(anchor))
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 17, anchorSpecs = listOf(anchor))
}
