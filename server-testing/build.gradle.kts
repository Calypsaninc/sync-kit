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
            // `api`: the tests it offers are written into the caller's own Kotest spec.
            api(libs.kotest.framework.engine)
            implementation(libs.kotest.assertions.core)
        }
    }
}

// It is tested by being used: in `server` on a store in memory, in `sqldelight-sample` on a real database.
