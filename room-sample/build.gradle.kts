import com.calypsan.synckit.gradle.failBelowDiscoveredTestCount
import org.jetbrains.kotlin.konan.target.HostManager

plugins {
    id("synckit.kmp.library")
}

kotlin {
    // Room's generated code declares some `var`s it never writes. The other warnings stay errors.
    compilerOptions { extraWarnings.set(false) }

    // Android apps use the JVM artifact.
    jvm()
    iosArm64()
    iosSimulatorArm64()
    linuxX64()
    linuxArm64()

    sourceSets {
        commonMain.dependencies {
            api(projects.clientRoom)
            api(projects.outboxRoom)
        }
        commonTest.dependencies {
            implementation(projects.clientTesting)
            implementation(projects.outboxTesting)
            implementation(libs.androidx.sqlite.bundled)
        }
    }
}

dependencies {
    for (target in listOf("Jvm", "IosArm64", "IosSimulatorArm64", "LinuxX64", "LinuxArm64")) {
        add("ksp$target", libs.androidx.room.compiler)
    }
}

// Collapse guards: see the contract module's build script.
val anchor = "com.calypsan.synckit.room.sample.RoomOutboxStoreTest"
failBelowDiscoveredTestCount("jvmTest", floor = 30, anchorSpecs = listOf(anchor))
if (HostManager.hostIsLinux) {
    failBelowDiscoveredTestCount("linuxX64Test", floor = 29, anchorSpecs = listOf(anchor))
}
if (HostManager.hostIsMac) {
    failBelowDiscoveredTestCount("iosSimulatorArm64Test", floor = 29, anchorSpecs = listOf(anchor))
}
