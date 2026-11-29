package dev.parity.mobile

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class InstrumentLogoTest {
    @Test fun densityUsesAvailablePhysicalSizes() {
        assertEquals(listOf(64, 64, 128, 128, 256, 256), listOf(24, 64, 65, 128, 144, 720).map(::logoSize))
    }

    @Test fun fallbackAndThemesUseKnownContentOnly() {
        assertEquals("SL", logoInitials("Synthetic Listing"))
        assertEquals("भब", logoInitials("भारत बाजार"))
        assertEquals("·", logoInitials(" - / "))
        val dark = "a".repeat(64)
        val generic = "b".repeat(64)
        val references = LogoRefs(generic, null, dark)
        assertEquals(dark, references.forTheme(true))
        assertEquals(generic, references.forTheme(false))
        assertNull(LogoRefs(null, null, dark).forTheme(false))
    }
}
