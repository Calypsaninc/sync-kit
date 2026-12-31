package com.calypsan.synckit.architecture

/**
 * [source] with line and block comments removed and string and char literals left intact.
 *
 * Literal-aware on purpose: a regex that deletes everything after `//` also deletes the tail of
 * `val u = "https://x"; register()`, hiding real code from the rule reading it.
 */
internal fun stripComments(source: String): String {
    val out = StringBuilder(source.length)
    var k = 0
    while (k < source.length) {
        val c = source[k]
        val next = if (k + 1 < source.length) source[k + 1] else ' '
        val literalEnd =
            when {
                c == '"' && next == '"' && k + 2 < source.length && source[k + 2] == '"' -> source.skipRawString(k)
                c == '"' -> source.skipQuotedLiteral(k, '"')
                c == '\'' -> source.skipQuotedLiteral(k, '\'')
                else -> -1
            }
        when {
            c == '/' && next == '/' -> {
                k = source.skipLineComment(k)
            }

            c == '/' && next == '*' -> {
                k = source.skipBlockComment(k).coerceAtMost(source.length)
            }

            literalEnd >= 0 -> {
                val end = literalEnd.coerceAtMost(source.length)
                out.append(source, k, end)
                k = end
            }

            else -> {
                out.append(c)
                k++
            }
        }
    }
    return out.toString()
}

private fun String.skipLineComment(start: Int): Int {
    var k = start
    while (k < length && this[k] != '\n') k++
    return k
}

private fun String.skipBlockComment(start: Int): Int {
    var k = start + 2
    while (k + 1 < length && !(this[k] == '*' && this[k + 1] == '/')) k++
    return k + 2
}

private fun String.skipRawString(start: Int): Int {
    var k = start + 3
    while (k + 2 < length && !(this[k] == '"' && this[k + 1] == '"' && this[k + 2] == '"')) k++
    return k + 3
}

/** Skip a `"..."` or `'x'` literal from its opening [quote], honouring backslash escapes. */
private fun String.skipQuotedLiteral(
    start: Int,
    quote: Char,
): Int {
    var k = start + 1
    while (k < length && this[k] != quote) {
        if (this[k] == '\\') k++
        k++
    }
    return k + 1
}
