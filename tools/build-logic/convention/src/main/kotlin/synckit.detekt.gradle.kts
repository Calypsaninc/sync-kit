import dev.detekt.gradle.Detekt

/*
 * Type-resolved detekt for this module. The root `detekt` task analyses every source directory, but without a
 * compilation classpath, so rules that need types (UnusedImport, IgnoredReturnValue, InjectDispatcher and others)
 * never fire there.
 *
 * The detekt plugin generates one typed task per JVM compilation (`detektMainJvm`, `detektTestJvm`); commonMain is
 * analysed with full types through them. Source sets with no JVM compilation keep the untyped pass only.
 */
plugins {
    id("dev.detekt")
}

detekt {
    buildUponDefaultConfig = true
    config.setFrom(rootProject.file("tools/detekt/detekt.yml"))
    parallel = true
}

// Generated sources (KSP) are not ours to fix. The spec captures a
// plain File, never the script, so the configuration cache can store it.
tasks.withType<Detekt>().configureEach {
    val generatedSources: File =
        project.layout.buildDirectory
            .get()
            .asFile
    exclude { it.file.startsWith(generatedSources) }
}

/** The type-resolved tasks: one per JVM compilation, whatever the compilation is called. */
fun isTypeResolved(name: String): Boolean =
    name.startsWith("detekt") &&
        name != "detekt" &&
        name != "detektGenerateConfig" &&
        !name.startsWith("detektBaseline") &&
        !name.endsWith("SourceSet")

tasks.named("detekt") {
    setDependsOn(tasks.withType<Detekt>().matching { isTypeResolved(it.name) })
}
