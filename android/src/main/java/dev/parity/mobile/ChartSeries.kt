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
    val base: Long
    private val shared = previousHistory?.takeIf { it.bars === history && overlay.isNotEmpty() }
    private val prefix = shared?.let { history.binarySearchBy(overlay.first().from, selector = ChartBar::from)
        .let { index -> if (index >= 0) index else -index - 1 } } ?: 0
    private val starts: DoubleArray
    private val averages: DoubleArray
    private val exponential: DoubleArray
    private val runs: IntArray
    private val sums: DoubleArray

    init {
        bars = if (overlay.isEmpty()) history else {
            val tail = ArrayList<ChartBar>(history.size - prefix + overlay.size)
            var index = prefix
            for (edition in overlay) {
                while (index < history.size && history[index].from < edition.from) tail.add(history[index++])
                if (index < history.size && history[index].from == edition.from) index++
                edition.bar?.let(tail::add)
            }
            while (index < history.size) tail.add(history[index++])
            if (prefix == 0) tail else PrefixedBars(history, prefix, tail)
        }
        base = shared?.base ?: bars.firstOrNull()?.open ?: 0L
        val length = bars.size - prefix
        starts = DoubleArray(length)
        averages = DoubleArray(length) { Double.NaN }
        exponential = DoubleArray(length) { Double.NaN }
        runs = IntArray(length)
        sums = DoubleArray(length)
        var run = if (prefix == 0) 0 else shared!!.runStart(prefix - 1)
        var sum = if (prefix == 0) 0.0 else shared!!.sumAt(prefix - 1)
        for (i in prefix until bars.size) {
            val offset = i - prefix
            val bar = bars[i]
            starts[offset] = bar.from.chartSeconds()
            if (i > 0 && !adjacent(bars[i - 1], bar)) {
                run = i
                sum = 0.0
            }
            runs[offset] = run
            val current = elapsed(bar.close, base)
            sum += current
            val count = i - run + 1
            if (count > PERIOD) sum -= elapsed(bars[i - PERIOD].close, base)
            sums[offset] = sum
            if (count >= PERIOD) {
                averages[offset] = sum / PERIOD
                exponential[offset] = if (count == PERIOD) averages[offset]
                    else current * EMA_WEIGHT + emaAt(i - 1) * (1.0 - EMA_WEIGHT)
            }
        }
    }

    fun startAt(index: Int): Double = if (index < prefix) shared!!.startAt(index) else starts[index - prefix]
    fun smaAt(index: Int): Double = if (index < prefix) shared!!.smaAt(index) else averages[index - prefix]
    fun emaAt(index: Int): Double = if (index < prefix) shared!!.emaAt(index) else exponential[index - prefix]
    private fun runStart(index: Int): Int = if (index < prefix) shared!!.runStart(index) else runs[index - prefix]
    private fun sumAt(index: Int): Double = if (index < prefix) shared!!.sumAt(index) else sums[index - prefix]

    /** First plotted candle start greater than or equal to time. */
    fun lower(time: Double): Int {
        var lo = 0
        var hi = bars.size
        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            if (startAt(mid) < time) lo = mid + 1 else hi = mid
        }
        return lo
    }

    private class PrefixedBars(
        private val history: List<ChartBar>, private val prefix: Int, private val tail: List<ChartBar>,
    ) : AbstractList<ChartBar>(), RandomAccess {
        override val size = prefix + tail.size
        override fun get(index: Int): ChartBar {
            if (index !in indices) throw IndexOutOfBoundsException(index.toString())
            return if (index < prefix) history[index] else tail[index - prefix]
        }
    }

    fun levelOfDetail(begin: Int, end: Int, left: Double, secondsPerBin: Double, output: MutableList<DisplayBar>) {
        output.clear()
        var bin = Double.NaN
        for (i in begin until end) {
            val b = bars[i]
            val nextBin = kotlin.math.floor((startAt(i) - left) / secondsPerBin)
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
        private const val EMA_WEIGHT = 2.0 / (PERIOD + 1)
    }
}

internal fun exactChartValue(value: BigInteger?, scale: Int): String =
    value?.let { java.math.BigDecimal(it, scale).toPlainString() } ?: "—"
