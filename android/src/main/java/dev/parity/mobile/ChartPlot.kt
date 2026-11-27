package dev.parity.mobile

import android.graphics.Canvas
import android.graphics.Paint
import android.graphics.Path
import android.graphics.RenderNode
import android.graphics.Typeface
import java.math.BigDecimal
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.Locale

internal data class PlotColors(val grid: Int, val text: Int, val up: Int, val down: Int, val average: Int, val area: Int)
internal data class PlotOptions(val style: ChartStyle, val volume: Boolean, val sma: Boolean, val ema: Boolean, val reference: Boolean)
internal data class Viewport(val end: Double? = null, val zoom: Double = 68.0, val offset: Double = 0.0)
internal data class TradeMarker(val price: BigDecimal, val label: String, val at: Instant? = null, val subdued: Boolean = false) {
    fun plot(scale: Int): PlotMarker? = runCatching {
        PlotMarker(price.movePointRight(scale).longValueExact(), "$label ${price.toPlainString()}", at?.chartSeconds(), subdued)
    }.getOrNull()
}
internal data class PlotMarker(val price: Long, val label: String, val time: Double?, val subdued: Boolean)
internal data class PlotFrame(
    val series: ChartSeries, val gaps: List<ChartGap>, val frame: ChartTimeframe, val zone: String,
    val scale: Int, val colors: PlotColors, val options: PlotOptions, val viewport: Viewport,
    val density: Float, val axisScale: Float = 1f, val editorial: Boolean = false,
)

internal fun decimal(value: Long, scale: Int) = BigDecimal.valueOf(value, scale).toPlainString()
internal fun PlotFrame.right(): Double = viewport.end ?: (series.bars.last().until.chartSeconds() + frame.seconds * 2.0)
internal fun PlotFrame.span() = frame.seconds * viewport.zoom
internal fun PlotFrame.plotWidth(width: Int): Float = (width - 69 * density * axisScale).coerceAtLeast(1f)
internal fun PlotFrame.timeGutter(): Float = 22 * density * axisScale

internal class Plot(font: Typeface? = null) {
    private val paint = Paint(Paint.ANTI_ALIAS_FLAG).apply { if (font != null) typeface = font }
    private val line = Path()
    private val area = Path()
    private val display = ArrayList<DisplayBar>(192)
    private var staticLayer: RenderNode? = null
    private var recorded: PlotFrame? = null
    private var formatterKey: Pair<String, String>? = null
    private var formatter: DateTimeFormatter? = null
    private var geometry: PlotFrame? = null
    private var width = 0
    private var height = 0
    private var rightEdge = 0f
    private var bottomEdge = 0f
    private var volumeEdge = 0f
    private var low = 0.0
    private var range = 1.0
    private var maxVolume = 1.0
    private var first = 0
    private var last = 0
    private var right = 0.0
    private var span = 1.0
    private val priceLabels = Array(5) { "" }
    private val timeLabels = Array(4) { "" }
    private var marker = ""

    private fun x(t: Double) = (rightEdge * (1.0 - (right - t) / span)).toFloat()
    private fun y(v: Double) = 8f + (bottomEdge - 16f) * (1.0 - (v - low) / range).toFloat()

    private fun prepare(p: PlotFrame, w: Int, h: Int) {
        val previous = geometry
        if (previous != null && previous.series === p.series && previous.viewport == p.viewport && previous.zone == p.zone &&
            previous.frame == p.frame && previous.scale == p.scale && previous.density == p.density &&
            previous.axisScale == p.axisScale && previous.options.volume == p.options.volume && w == width && h == height) return
        geometry = p
        width = w
        height = h
        rightEdge = p.plotWidth(w)
        volumeEdge = (h - p.timeGutter()).coerceAtLeast(18f)
        bottomEdge = if (p.options.volume) volumeEdge * 0.79f else volumeEdge
        right = p.right()
        span = p.span()
        val left = right - span
        first = (p.series.lower(left) - 1).coerceAtLeast(0)
        last = (p.series.lower(p.right()) + 1).coerceAtMost(p.series.bars.size)
        p.series.levelOfDetail(first, last, left, p.span() / (rightEdge / (3f * p.density)).coerceAtLeast(1f), display)
        var high = Double.NEGATIVE_INFINITY
        low = Double.POSITIVE_INFINITY
        maxVolume = 1.0
        for ((bar) in display) {
            high = maxOf(high, elapsed(bar.high, p.series.base))
            low = minOf(low, elapsed(bar.low, p.series.base))
            maxVolume = maxOf(maxVolume, bar.volume?.toDouble() ?: 0.0)
        }
        if (!low.isFinite()) { low = 0.0; high = 1.0 }
        val pad = ((high - low) * 0.12).coerceAtLeast(1.0)
        range = high - low + pad * 2
        low += p.viewport.offset * range - pad
        val base = BigDecimal.valueOf(p.series.base, p.scale)
        for (i in priceLabels.indices) {
            priceLabels[i] = base.add(BigDecimal.valueOf(low + (4 - i) * range / 4).movePointLeft(p.scale))
                .setScale(p.scale, java.math.RoundingMode.HALF_EVEN).toPlainString()
        }
        val pattern = if (span < 86400) "HH:mm" else if (span < 32 * 86400) "MMM d" else "MMM yy"
        if (formatterKey?.first != pattern || formatterKey?.second != p.zone) {
            formatterKey = pattern to p.zone
            formatter = DateTimeFormatter.ofPattern(pattern, Locale.getDefault()).withZone(ZoneId.of(p.zone))
        }
        val timeFormat = checkNotNull(formatter)
        for (i in timeLabels.indices) {
            timeLabels[i] = timeFormat.format(Instant.ofEpochSecond((left + (i + 0.35) * span / 4).toLong()))
        }
        marker = decimal(p.series.bars.last().close, p.scale)
    }

    fun draw(c: Canvas, w: Int, h: Int, p: PlotFrame, selected: Double? = null, trading: List<PlotMarker> = emptyList()) {
        if (p.series.bars.isEmpty() || w < 10 || h < 20) return
        prepare(p, w, h)
        if (c.isHardwareAccelerated) {
            val layer = staticLayer ?: RenderNode("Parity chart").also { staticLayer = it }
            if (recorded != p || layer.width != w || layer.height != h || !layer.hasDisplayList()) {
                layer.setPosition(0, 0, w, h)
                val recorder = layer.beginRecording(w, h)
                try {
                    drawBase(recorder, p)
                } finally {
                    layer.endRecording()
                }
                recorded = p
            }
            c.drawRenderNode(layer)
        } else {
            drawBase(c, p)
        }
        if (trading.isNotEmpty()) drawTrading(c, p, trading)
        selected?.let { time -> selected(time)?.let { drawCrosshair(c, p, it.candle) } }
    }

    private fun drawTrading(c: Canvas, p: PlotFrame, markers: List<PlotMarker>) {
        paint.textSize = 10f * p.density * p.axisScale
        paint.strokeWidth = p.density
        paint.style = Paint.Style.FILL
        for (i in markers.indices) {
            val marker = markers[i]
            val ordinate = y(elapsed(marker.price, p.series.base))
            if (ordinate < 8f || ordinate > bottomEdge - 8f) continue
            paint.color = when {
                marker.subdued -> p.colors.average
                p.editorial -> p.colors.text
                else -> p.colors.up
            }
            val stamp = marker.time
            if (stamp == null) {
                c.drawLine(0f, ordinate, rightEdge, ordinate, paint)
                c.drawText(marker.label, 5f * p.density, ordinate - 3f * p.density, paint)
            } else {
                val abscissa = x(stamp)
                if (abscissa < 0 || abscissa > rightEdge) continue
                c.drawCircle(abscissa, ordinate, 3f * p.density, paint)
            }
        }
    }

    private fun drawBase(c: Canvas, p: PlotFrame) {
        val d = p.density
        val textUnit = d * p.axisScale
        paint.textSize = 10f * textUnit
        paint.strokeWidth = d
        paint.style = Paint.Style.FILL
        paint.color = p.colors.grid
        c.drawLine(rightEdge, 0f, rightEdge, volumeEdge, paint)
        for (i in priceLabels.indices) {
            val y = 8f + (bottomEdge - 16f) * i / 4
            paint.color = p.colors.grid
            c.drawLine(0f, y, rightEdge, y, paint)
            paint.color = p.colors.text
            c.drawText(priceLabels[i], rightEdge + 5 * d, y.coerceAtLeast(10 * textUnit) + 3 * d, paint)
        }
        for (i in timeLabels.indices) {
            val x = (i + 0.35f) * rightEdge / 4
            paint.color = p.colors.grid
            c.drawLine(x, 0f, x, volumeEdge, paint)
            paint.color = p.colors.text
            c.drawText(timeLabels[i], x, volumeEdge + 15 * textUnit, paint)
        }
        c.save()
        c.clipRect(0f, 0f, rightEdge, volumeEdge)
        paint.color = p.colors.grid
        for (gap in p.gaps) {
            c.drawRect(x(gap.from.chartSeconds()), 0f, x(gap.until.chartSeconds()), volumeEdge, paint)
        }
        if (p.options.style != ChartStyle.Candle) drawTrace(c, p)
        val half = (rightEdge * p.frame.seconds / p.span() * .34).toFloat().coerceIn(1f, 10f * d)
        for ((bar, count) in display) {
            val l = x(bar.from.chartSeconds())
            val r = x(bar.until.chartSeconds())
            val width = if (count > 1) (r - l) * .34f else half
            val x = (l + r) * .5f
            paint.color = if (bar.close >= bar.open) p.colors.up else p.colors.down
            paint.alpha = if (bar.phase >= 3 && bar.quality and 1 != 0) 255 else 150
            if (p.options.volume && bar.volume != null) {
                paint.alpha = if (bar.volumeComplete) 105 else 55
                val volumeTop = volumeEdge - (volumeEdge - bottomEdge) * (bar.volume.toDouble() / maxVolume).toFloat()
                c.drawRect(x - width, volumeTop, x + width, volumeEdge, paint)
                paint.alpha = if (bar.phase >= 3 && bar.quality and 1 != 0) 255 else 150
            }
            if (p.options.style == ChartStyle.Candle) {
                c.drawLine(x, y(elapsed(bar.high, p.series.base)), x, y(elapsed(bar.low, p.series.base)), paint)
                val open = y(elapsed(bar.open, p.series.base))
                val close = y(elapsed(bar.close, p.series.base))
                val top = minOf(open, close)
                val hollow = p.editorial && bar.close > bar.open && width >= d
                if (hollow) paint.style = Paint.Style.STROKE
                c.drawRect(x - width, top, x + width, maxOf(open, close, top + d), paint)
                if (hollow) paint.style = Paint.Style.FILL
            }
        }
        if (p.options.sma) indicator(c, p, false, p.colors.average)
        if (p.options.ema) indicator(c, p, true, p.colors.down)
        if (p.options.reference) {
            paint.color = p.colors.text
            val reference = y(elapsed(p.series.bars.last().open, p.series.base))
            c.drawLine(0f, reference, rightEdge, reference, paint)
        }
        val markerY = y(elapsed(p.series.bars.last().close, p.series.base))
        paint.color = p.colors.up
        paint.alpha = 155
        c.drawLine(0f, markerY, rightEdge, markerY, paint)
        c.restore()
        if (markerY in 9f * d..bottomEdge) {
            paint.color = p.colors.up
            paint.alpha = 255
            c.drawText(marker, rightEdge + 5 * d, markerY - 2 * d, paint)
        }
    }

    private fun drawCrosshair(c: Canvas, p: PlotFrame, bar: ChartBar) {
        val at = x((bar.from.chartSeconds() + bar.until.chartSeconds()) * .5)
        val atY = y(elapsed(bar.close, p.series.base))
        paint.color = p.colors.text
        paint.style = Paint.Style.FILL
        paint.strokeWidth = p.density
        c.save()
        c.clipRect(0f, 0f, rightEdge, volumeEdge)
        c.drawLine(at, 0f, at, volumeEdge, paint)
        c.drawLine(0f, atY, rightEdge, atY, paint)
        c.drawCircle(at, atY, 3 * p.density, paint)
        c.restore()
    }

    private fun drawTrace(c: Canvas, p: PlotFrame) {
        line.reset()
        area.reset()
        var previous: ChartBar? = null
        var end = 0f
        for ((bar) in display) {
            val at = x((bar.from.chartSeconds() + bar.until.chartSeconds()) * .5)
            val value = y(elapsed(bar.close, p.series.base))
            if (previous?.let { adjacent(it, bar) } == true) {
                line.lineTo(at, value)
                area.lineTo(at, value)
            } else {
                if (previous != null) { area.lineTo(end, bottomEdge); area.close() }
                area.moveTo(at, bottomEdge)
                area.lineTo(at, value)
                line.moveTo(at, value)
            }
            end = at
            previous = bar
        }
        if (previous != null) { area.lineTo(end, bottomEdge); area.close() }
        if (p.options.style == ChartStyle.Area) {
            paint.color = p.colors.area
            c.drawPath(area, paint)
        }
        paint.color = p.colors.up
        paint.style = Paint.Style.STROKE
        paint.strokeWidth = 1.5f * p.density
        c.drawPath(line, paint)
        paint.style = Paint.Style.FILL
    }

    private fun indicator(c: Canvas, p: PlotFrame, ema: Boolean, color: Int) {
        var connected = false
        line.reset()
        for (i in first until last) {
            val value = if (ema) p.series.emaAt(i) else p.series.smaAt(i)
            if (!value.isFinite()) { connected = false; continue }
            val b = p.series.bars[i]
            val x = x((b.from.chartSeconds() + b.until.chartSeconds()) * .5)
            val y = y(value)
            if (connected && adjacent(p.series.bars[i - 1], b)) line.lineTo(x, y) else line.moveTo(x, y)
            connected = true
        }
        paint.color = color
        paint.style = Paint.Style.STROKE
        c.drawPath(line, paint)
        paint.style = Paint.Style.FILL
    }

    fun selected(t: Double): DisplayBar? = display.firstOrNull { t >= it.candle.from.chartSeconds() && t < it.candle.until.chartSeconds() }

    fun inspect(p: PlotFrame, t: Double, w: Int, h: Int): DisplayBar? {
        if (w <= 0 || h <= 0) return null
        prepare(p, w, h)
        return selected(t)
    }
}
