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
            api(projects.outbox)
            // `api`: the tests it offers are written into the caller's own Kotest spec.
            api(libs.kotest.framework.engine)
            implementation(libs.kotest.assertions.core)
        }
    }
}

// Collapse guards: see the contract module's build script.
val anchor = "com.calypsan.synckit.outbox.testing.InMemoryOutboxStoreTest"
failBelowDiscoveredTestCount("jvmTest", floor = 14, anchorSpecs = listOf(anchor))
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 14, anchorSpecs = listOf(anchor))
}
if (HostManager.hostIsMac) {
    failBelowDiscoveredTestCount("iosSimulatorArm64Test", floor = 14, anchorSpecs = listOf(anchor))
}
