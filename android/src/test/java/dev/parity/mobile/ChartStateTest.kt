package dev.parity.mobile

import java.math.BigInteger
import java.time.Instant
import java.time.LocalDate
import org.junit.Assert.*
import org.junit.Test

class ChartStateTest {
    private val start = Instant.parse("2026-11-26T00:00:00Z")
    private val date = LocalDate.parse("2026-11-26")

    private fun bar(minute: Long, close: Long = 100, session: Int = 7, volume: BigInteger? = BigInteger.ZERO): ChartBar {
        val from = start.plusSeconds(minute * 60)
        return ChartBar(from, from.plusSeconds(60), session, date, 100, maxOf(close, 102), minOf(close, 96),
            close, volume, volume != null, 3, 1, false, true)
    }

    @Test fun olderPagesCannotUndoCorrectionOrResurrectTombstone() {
        val archive = ChartArchive()
        val original = bar(1)
        val corrected = original.copy(close = 102)
        val older = ChartEdition(original.from, 1u, 10, original)
        archive.page(listOf(older))
        archive.update(ChartEdition(original.from, 3u, null, corrected))
        archive.page(listOf(older))
        assertEquals(corrected, ChartSeries(archive.archive, archive.overlay()).bars.single())
        archive.page(listOf(ChartEdition(original.from, 4u, 33, null), older))
        archive.update(ChartEdition(original.from, 3u, null, corrected))
        assertTrue(ChartSeries(archive.archive, archive.overlay()).bars.isEmpty())
    }

    @Test fun aggregateKeepsWideVolumeExtremaAndSessionBounds() {
        val quantity = BigInteger.ONE.shiftLeft(68)
        val first = bar(0, 104, volume = quantity).copy(low = -12)
        val second = bar(1, 97, volume = quantity).copy(high = 202)
        val other = bar(2, session = 12, volume = null)
        val series = ChartSeries(listOf(first, second, other), emptyList())
        val output = arrayListOf<DisplayBar>()
        series.levelOfDetail(0, 3, start.chartSeconds(), 900.0, output)
        assertEquals(2, output.size)
        assertEquals(2, output[0].count)
        val combined = output[0].candle
        assertEquals(listOf(100L, 202L, -12L, 97L), listOf(combined.open, combined.high, combined.low, combined.close))
        assertEquals(quantity.add(quantity), combined.volume)
        assertNull(output[1].candle.volume)
        assertEquals("0.000", exactChartValue(BigInteger.ZERO, 3))
        assertEquals(2.0, elapsed(Long.MAX_VALUE, Long.MAX_VALUE - 2), 0.0)
    }

    @Test fun indicatorsWarmUpAfterAnActualGap() {
        val bars = (0L..10L).filter { it != 9L }.map { bar(it, 100 + it) }
        val series = ChartSeries(bars, emptyList())
        assertEquals(4.0, series.smaAt(8), 0.0)
        assertEquals(4.0, series.emaAt(8), 0.0)
        assertTrue(series.smaAt(series.bars.lastIndex).isNaN())
        assertEquals(9, series.lower(start.plusSeconds(600).chartSeconds()))
    }

    @Test fun lateOverlayReusesWarmIndicatorsAndKeepsFocalTime() {
        val rows = (0L..19L).map { bar(it, 100 + it) }
        val baseline = ChartSeries(rows, emptyList())
        val revised = rows[17].copy(close = 108)
        val overlay = listOf(ChartEdition(revised.from, 2u, null, revised))
        val updated = ChartSeries(rows, overlay, baseline)
        val full = ChartSeries(rows, overlay)
        for (i in full.bars.indices) {
            assertEquals(full.smaAt(i), updated.smaAt(i), 0.0)
            assertEquals(full.emaAt(i), updated.emaAt(i), 0.0)
        }
        val anchor = 0.36
        val timeBefore = 50_000.0 - (1 - anchor) * 4_000
        val nextRight = zoomRight(50_000.0, 4_000.0, 2_000.0, anchor, 0.0)
        assertEquals(timeBefore, nextRight - (1 - anchor) * 2_000, 1e-9)
    }

    @Test fun sharedHundredThousandBarHistoryMatchesFullReconstruction() {
        val rows = (0L until 100_000L).map { bar(it, 100 + it % 19) }
        val history = rows.drop(128)
        val baseline = ChartSeries(history, emptyList())
        val revised = history[history.lastIndex - 15].let { it.copy(close = 85, low = 85) }
        val dropped = history[history.lastIndex - 4]
        val live = bar(100_000, 112)
        val overlay = listOf(ChartEdition(revised.from, 2u, null, revised),
            ChartEdition(dropped.from, 3u, null, null), ChartEdition(live.from, 1u, null, live))
        fun compare(actual: ChartSeries, expected: ChartSeries) {
            assertEquals(expected.bars, actual.bars)
            for (i in expected.bars.indices) {
                assertEquals(expected.startAt(i), actual.startAt(i), 0.0)
                assertEquals(expected.smaAt(i), actual.smaAt(i), 0.0)
                assertEquals(expected.emaAt(i), actual.emaAt(i), 0.0)
            }
        }
        compare(ChartSeries(history, overlay, baseline), ChartSeries(history, overlay))
        compare(ChartSeries(rows, overlay, ChartSeries(rows, emptyList())), ChartSeries(rows, overlay))
        assertEquals(history.last(), baseline.bars.last())
    }

    @Test fun orderInputKeepsExactScaleAndRejectsInvalidTicksAndLots() {
        assertEquals("2.005", exact("2.005", 3, BigInteger.valueOf(5), false))
        assertNull(exact("2.003", 3, BigInteger.valueOf(5), false))
        assertNull(exact("0.6", 1, BigInteger.valueOf(5), false))
        assertNull(exact("1e3", 0, BigInteger.ONE, false))
        assertNull(exact("9223372036854775808", 0, BigInteger.ONE, false))
        assertEquals("-1.25", exact("-1.25", 2, BigInteger.valueOf(25), true))
        assertNull(exact("-1.25", 2, BigInteger.valueOf(25), false))
    }
}
