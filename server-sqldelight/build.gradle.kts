plugins {
    id("synckit.kmp.library")
}

kotlin {
    jvm()
    linuxX64()
    linuxArm64()

    sourceSets {
        commonMain.dependencies {
            api(projects.server)
            // `api`: the app hands over the driver of its own database.
            api(libs.sqldelight.runtime)
            implementation(libs.kotlinx.coroutines.core)
        }
    }
}

// Its tests are in sqldelight-sample, on the database of an app.
