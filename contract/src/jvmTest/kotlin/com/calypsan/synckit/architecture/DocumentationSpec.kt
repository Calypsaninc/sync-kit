package com.calypsan.synckit.architecture

import com.lemonappdev.konsist.api.Konsist
import com.lemonappdev.konsist.api.container.KoScope
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldNotBeEmpty
import io.kotest.matchers.shouldBe

/** The public top-level types in this scope that have no KDoc. A sealed variant is described by its parent. */
private fun KoScope.undocumentedTypes(): List<String> =
    publicTopLevelTypes().filterNot { [_, hasKDoc] -> hasKDoc }.map { [name, _] -> name }

private fun KoScope.publicTopLevelTypes(): List<Pair<String, Boolean>> {
    val classes = classes().filter { it.isTopLevel && it.hasPublicOrDefaultModifier }.map { it.name to it.hasKDoc }
    val interfaces =
        interfaces().filter { it.isTopLevel && it.hasPublicOrDefaultModifier }.map { it.name to it.hasKDoc }
    val objects = objects().filter { it.isTopLevel && it.hasPublicOrDefaultModifier }.map { it.name to it.hasKDoc }
    return classes + interfaces + objects
}

/** A public shared type is read in every app that uses the library, where its KDoc is the only context a reader has. */
class DocumentationSpec :
    FunSpec({
        test("every public top-level type in shared code has KDoc") {
            val shared =
                Konsist
                    .scopeFromDirectories(EXPECTED_MODULES.map { "$it/src" })
                    .slice { it.sourceSetName == "commonMain" }
            shared.publicTopLevelTypes().shouldNotBeEmpty()
            shared.undocumentedTypes() shouldBe []
        }
    })
