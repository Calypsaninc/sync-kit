package com.calypsan.synckit.gradle

import org.gradle.api.Project
import org.gradle.api.artifacts.VersionCatalogsExtension

/**
 * The JDK every module builds and tests with: the catalog's `jdk` version. Pinned so a newer local or daemon JDK can't
 * shift validation. Published bytecode has its own, lower level (`synckit.kmp.library`).
 */
val Project.syncKitJdk: Int
    get() =
        extensions
            .getByType(VersionCatalogsExtension::class.java)
            .named("libs")
            .findVersion("jdk")
            .get()
            .requiredVersion
            .toInt()
