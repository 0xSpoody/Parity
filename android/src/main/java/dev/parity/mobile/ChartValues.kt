package dev.parity.mobile

import java.math.BigInteger
import java.time.Instant
import java.time.LocalDate

internal data class ChartTimeframe(val code: Int, val label: String, val seconds: Long) {
    companion object {
        val candidates = listOf(ChartTimeframe(5,"1m",60),ChartTimeframe(7,"5m",300),ChartTimeframe(8,"15m",900),
            ChartTimeframe(10,"1h",3600),ChartTimeframe(13,"1D",86400),ChartTimeframe(14,"1W",604800),ChartTimeframe(15,"1M",2592000))
        val initial = candidates.first()
    }
}

/** Coefficients and times are exact. Only the drawing and indicator layers use screen coordinates. */
internal data class ChartBar(
    val from: Instant, val until: Instant, val session: Int?, val tradingDate: LocalDate,
    val open: Long, val high: Long, val low: Long, val close: Long, val volume: BigInteger?,
    val volumeComplete: Boolean, val phase: Int, val quality: Int, val clipped: Boolean, val calendarComplete: Boolean,
    val timeQuality: Int = 1,
) {
    init { require(from < until && high >= maxOf(open, close) && low <= minOf(open, close) && volume?.signum() != -1) }
}

internal data class ChartEdition(val from: Instant, val revision: ULong, val edition: Long?, val bar: ChartBar?) {
    init { require(revision > 0uL && edition?.let { it > 0 } != false && (bar == null || bar.from == from)) }
}
internal data class ChartGap(val from: Instant, val until: Instant, val reason: String)
