import com.calypsan.synckit.gradle.failBelowDiscoveredTestCount
import org.jetbrains.kotlin.konan.target.HostManager

plugins {
    id("synckit.kmp.library")
    alias(libs.plugins.sqldelight)
}

kotlin {
    jvm()
    linuxX64 {
        // SQLite comes from the system, in one of two places depending on the distribution. It may need a newer C library
        // than the one Kotlin links with; the system has that too when the program runs.
        binaries.all {
            linkerOpts("-L/usr/lib", "-L/usr/lib/x86_64-linux-gnu", "-lsqlite3", "--allow-shlib-undefined")
        }
    }
    linuxArm64()

    sourceSets {
        commonMain.dependencies {
            api(projects.serverSqldelight)
        }
        commonTest.dependencies {
            implementation(projects.serverTesting)
            implementation(projects.clientTesting)
            implementation(projects.outboxTesting)
            implementation(libs.kotlinx.coroutines.core)
        }
        jvmTest.dependencies {
            implementation(libs.sqldelight.driver.jvm)
        }
        linuxTest.dependencies {
            implementation(libs.sqldelight.driver.native)
        }
    }
}

sqldelight {
    databases {
        create("SampleDatabase") {
            packageName.set("com.calypsan.synckit.server.sample")
        }
    }
}

// Collapse guards: see the contract module's build script.
val anchors =
    listOf(
        "com.calypsan.synckit.server.sample.SqlDelightServerStoreTest",
        "com.calypsan.synckit.server.sample.EndToEndTest",
    )
failBelowDiscoveredTestCount("jvmTest", floor = 37, anchorSpecs = anchors)
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 37, anchorSpecs = anchors)
}
