rootProject.name = "sync-kit"
enableFeaturePreview("TYPESAFE_PROJECT_ACCESSORS")

pluginManagement {
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

// Minimum versions for vulnerable transitive JVM dependencies (also applied by tools/build-logic).
apply(from = "gradle/security-floors.settings.gradle.kts")

dependencyResolutionManagement {
    repositories {
        google {
            content { includeGroupByRegex("androidx\\..*") }
        }
        mavenCentral()
    }
}

includeBuild("tools/build-logic")

include(":client")
include(":client-room")
include(":client-testing")
include(":contract")
include(":outbox")
include(":outbox-room")
include(":outbox-testing")
include(":room-sample")
include(":server")
include(":server-sqldelight")
include(":server-testing")
include(":sqldelight-sample")
