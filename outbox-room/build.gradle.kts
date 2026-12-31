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
            // `api`: the app lists the tables in its own database, and Room's compiler reads them from here.
            api(projects.outbox)
            api(libs.androidx.room.runtime)
        }
    }
}

// Its tests are in outbox-room-sample: Room writes a store's code only for an app that has a database.
