package dev.parity.mobile

import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.luminance
import java.math.BigInteger
import java.util.Locale
import org.junit.Assert.*
import org.junit.Test

class PremiumPresentationTest {
    @Test fun financeAndControlsMeetContrastThresholdsOnEachSurface() {
        fun ratio(a: Color, b: Color): Float {
            val low = minOf(a.luminance(), b.luminance())
            val high = maxOf(a.luminance(), b.luminance())
            return (high + .05f) / (low + .05f)
        }
        for (p in listOf(Carbon, Porcelain)) {
            for (surface in listOf(p.canvas, p.surface, p.elevated)) {
                for (tone in listOf(p.ink, p.quiet, p.positive, p.negative, p.caution)) {
                    val contrast = ratio(tone, surface)
                    assertTrue("Text contrast $tone on $surface: $contrast", contrast >= 4.5)
                }
                assertTrue("Control contrast: ${ratio(p.control, surface)}", ratio(p.control, surface) >= 3)
            }
        }
    }

    @Test fun decimalEntryDoesNotRoundOrInterpretGrouping() {
        val tick = BigInteger.valueOf(5)
        assertEquals("2.005", exactEntry("2,005", Locale.FRANCE, 3, tick, false))
        assertEquals("2.005", exactEntry("2.005", Locale.FRANCE, 3, tick, false))
        assertEquals("-2.005", exactEntry("\u2212\u0968.\u0966\u0966\u096b", Locale.forLanguageTag("hi-IN"), 3, tick, true))
        assertNull(exactEntry("2,005", Locale.US, 3, tick, false))
        assertNull(exactEntry("2,003", Locale.FRANCE, 3, tick, false))
        assertNull(exactEntry("1,000.005", Locale.FRANCE, 3, tick, false))
        assertNull(exactEntry("1.000", Locale.GERMANY, 3, tick, false))
        assertEquals("2.005", exactEntry(entryText("2.005", Locale.GERMANY), Locale.GERMANY, 3, tick, false))
        assertNull(exactEntry("9223372036854775808", Locale.US, 0, BigInteger.ONE, false))
        assertEquals("9223372036854775807", exactEntry("9223372036854775807", Locale.US, 0, BigInteger.ONE, false))
    }
}
