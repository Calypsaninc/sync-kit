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
            // `api`: callers pass and receive the types of all three.
            api(projects.contract)
            api(libs.kotlinx.coroutines.core)
            api(libs.kotlinx.serialization.json)
        }
        commonTest.dependencies {
            implementation(projects.outboxTesting)
        }
    }
}

// Collapse guards: see the contract module's build script.
val anchor = "com.calypsan.synckit.outbox.OutboxTest"
failBelowDiscoveredTestCount("jvmTest", floor = 66, anchorSpecs = listOf(anchor))
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 66, anchorSpecs = listOf(anchor))
}
if (HostManager.hostIsMac) {
    failBelowDiscoveredTestCount("iosSimulatorArm64Test", floor = 66, anchorSpecs = listOf(anchor))
}
