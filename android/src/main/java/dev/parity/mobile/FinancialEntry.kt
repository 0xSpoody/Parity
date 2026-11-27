package dev.parity.mobile

import java.math.BigInteger
import java.text.DecimalFormatSymbols
import java.util.Locale

/** Accept the locale decimal separator and decimal digits, with no grouping or rounding. */
internal fun exactEntry(
    raw: String, locale: Locale, scale: Int, increment: BigInteger, signed: Boolean, maximum: BigInteger? = null,
): String? {
    if (raw.length !in 1..39) return null
    val symbols = DecimalFormatSymbols.getInstance(locale)
    val wire = buildString(raw.length) {
        for (char in raw) {
            val digit = Character.digit(char, 10)
            when {
                digit >= 0 -> append(('0'.code + digit).toChar())
                char == symbols.decimalSeparator || char == '.' && symbols.groupingSeparator != '.' -> append('.')
                char == '-' || char == '\u2212' -> append('-')
                else -> return null
            }
        }
    }
    return exact(wire, scale, increment, signed, maximum)
}

internal fun entryText(value: String, locale: Locale): String =
    value.replace('.', DecimalFormatSymbols.getInstance(locale).decimalSeparator)
