package dev.parity.mobile

import java.math.BigInteger
import java.time.Instant
import kotlin.math.max
import kotlin.math.min

internal enum class ChartStyle { Candle, Line, Area }

internal data class DisplayBar(val candle: ChartBar, val count: Int = 1)

internal fun elapsed(value: Long, base: Long): Double {
    val delta = value - base
    return if ((value xor base) and (value xor delta) < 0) value.toDouble() - base.toDouble() else delta.toDouble()
}

internal fun Instant.chartSeconds() = epochSecond + nano / 1_000_000_000.0

internal fun zoomRight(right: Double, previousSpan: Double, newSpan: Double, anchor: Double, pan: Double) =
    right + (1.0 - anchor) * (newSpan - previousSpan) - pan

internal fun adjacent(a: ChartBar, b: ChartBar): Boolean =
    a.until == b.from && a.session == b.session && (a.session == null || a.tradingDate == b.tradingDate) &&
        a.calendarComplete && b.calendarComplete && a.quality and 4 == 0 && b.quality and 4 == 0

internal fun combineDisplay(first: DisplayBar, next: ChartBar): DisplayBar {
    val a = first.candle
    require(adjacent(a, next) && a.session != null && a.phase == next.phase && a.quality == next.quality &&
        a.volumeComplete == next.volumeComplete && a.clipped == next.clipped && a.timeQuality == next.timeQuality)
    return DisplayBar(a.copy(
        until = next.until, high = max(a.high, next.high), low = min(a.low, next.low), close = next.close,
        volume = if (a.volume == null || next.volume == null) null else a.volume.add(next.volume),
    ), first.count + 1)
}

internal class ChartSeries(
    history: List<ChartBar>, overlay: List<ChartEdition>, previousHistory: ChartSeries? = null,
) {
    val bars: List<ChartBar>
    val starts: DoubleArray
    val base: Long
    val zoneIndependentSma: DoubleArray
    val zoneIndependentEma: DoubleArray
    private val runStart: IntArray

    init {
        if (overlay.isEmpty()) {
            bars = history
        } else {
            val combined = ArrayList<ChartBar>(history.size + overlay.size)
            var index = 0
            for (edition in overlay) {
                while (index < history.size && history[index].from < edition.from) combined.add(history[index++])
                if (index < history.size && history[index].from == edition.from) index++
                edition.bar?.let(combined::add)
            }
            while (index < history.size) combined.add(history[index++])
            bars = combined
        }
        base = previousHistory?.base ?: bars.firstOrNull()?.open ?: 0L
        val prefix = if (previousHistory != null && overlay.isNotEmpty())
            previousHistory.lower(overlay.first().from.chartSeconds()) else 0
        starts = DoubleArray(bars.size)
        runStart = IntArray(bars.size)
        zoneIndependentSma = DoubleArray(bars.size) { Double.NaN }
        zoneIndependentEma = DoubleArray(bars.size) { Double.NaN }
        if (prefix > 0 && previousHistory != null) {
            previousHistory.starts.copyInto(starts, endIndex = prefix)
            previousHistory.runStart.copyInto(runStart, endIndex = prefix)
            previousHistory.zoneIndependentSma.copyInto(zoneIndependentSma, endIndex = prefix)
            previousHistory.zoneIndependentEma.copyInto(zoneIndependentEma, endIndex = prefix)
        }
        var start = if (prefix == 0) 0 else runStart[prefix - 1]
        var sum = 0.0
        for (i in maxOf(start, prefix - PERIOD) until prefix) sum += elapsed(bars[i].close, base)
        for (i in prefix until bars.size) {
            starts[i] = bars[i].from.chartSeconds()
            if (i > 0 && !adjacent(bars[i - 1], bars[i])) {
                start = i
                sum = 0.0
            }
            runStart[i] = start
            val current = elapsed(bars[i].close, base)
            sum += current
            val count = i - start + 1
            if (count > PERIOD) sum -= elapsed(bars[i - PERIOD].close, base)
            if (count >= PERIOD) {
                zoneIndependentSma[i] = sum / PERIOD
                zoneIndependentEma[i] = if (count == PERIOD) zoneIndependentSma[i]
                    else current * (2.0 / (PERIOD + 1)) + zoneIndependentEma[i - 1] * (1.0 - 2.0 / (PERIOD + 1))
            }
        }
    }

    /** First exact candle start greater than or equal to time. */
    fun lower(time: Double): Int {
        var lo = 0
        var hi = starts.size
        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            if (starts[mid] < time) lo = mid + 1 else hi = mid
        }
        return lo
    }

    fun levelOfDetail(begin: Int, end: Int, left: Double, secondsPerBin: Double, output: MutableList<DisplayBar>) {
        output.clear()
        var bin = Double.NaN
        for (i in begin until end) {
            val b = bars[i]
            val nextBin = kotlin.math.floor((starts[i] - left) / secondsPerBin)
            val prior = output.lastOrNull()?.candle
            if (nextBin == bin && prior != null && prior.session != null && adjacent(prior, b) &&
                prior.phase == b.phase && prior.quality == b.quality && prior.volumeComplete == b.volumeComplete &&
                prior.clipped == b.clipped && prior.timeQuality == b.timeQuality) {
                output[output.lastIndex] = combineDisplay(output.last(), b)
            } else {
                output.add(DisplayBar(b))
            }
            bin = nextBin
        }
    }

    companion object {
        const val PERIOD = 9
    }
}

internal fun exactChartValue(value: BigInteger?, scale: Int): String =
    value?.let { java.math.BigDecimal(it, scale).toPlainString() } ?: "—"
