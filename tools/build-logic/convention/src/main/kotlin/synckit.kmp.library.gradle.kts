import com.calypsan.synckit.gradle.syncKitJdk
import com.calypsan.synckit.gradle.useStrictKotestEquality
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmCompilerOptions
import org.jetbrains.kotlin.gradle.plugin.KotlinPlatformType

/*
 * Convention for every module: the pinned JDK, the project-wide compiler args, Kotest on every lane, and
 * type-resolved detekt. Module scripts declare only what is theirs: targets and dependencies.
 *
 * Plugin ORDER matters: KSP must be applied before Kotest. Kotest 6 generates the Kotlin/Native test entry
 * point through KSP; applied after Kotest, the processor is never registered and native lanes silently run
 * only kotlin.test specs.
 */
plugins {
    id("org.jetbrains.kotlin.multiplatform")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("com.google.devtools.ksp")
    id("io.kotest")
    id("synckit.detekt")
    id("synckit.kmp.compiler")
}

val libs = extensions.getByType<VersionCatalogsExtension>().named("libs")

kotlin {
    jvmToolchain(syncKitJdk)

    // Built on the pinned JDK, published as Java 17: Android apps use the JVM artifact and cannot read newer
    // bytecode. `-Xjdk-release` also keeps newer JDK APIs from being called by accident.
    targets.configureEach {
        if (platformType == KotlinPlatformType.jvm) {
            compilations.named("main") {
                compileTaskProvider.configure {
                    compilerOptions {
                        if (this is KotlinJvmCompilerOptions) {
                            jvmTarget.set(JvmTarget.JVM_17)
                            freeCompilerArgs.add("-Xjdk-release=17")
                        }
                    }
                }
            }
        }
    }

    sourceSets.configureEach {
        when (name) {
            "commonTest" -> {
                dependencies {
                    implementation(libs.findLibrary("kotest-framework-engine").get())
                    implementation(libs.findLibrary("kotest-assertions-core").get())
                }
            }

            "jvmTest" -> {
                dependencies { implementation(libs.findLibrary("kotest-runner-junit5").get()) }
            }
        }
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    useStrictKotestEquality()
}
