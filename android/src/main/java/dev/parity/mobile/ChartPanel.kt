package dev.parity.mobile

import android.graphics.Canvas
import android.graphics.Paint
import android.graphics.Path
import android.view.View
import androidx.compose.foundation.Canvas as ComposeCanvas
import androidx.compose.foundation.gestures.awaitEachGesture
import androidx.compose.foundation.gestures.awaitFirstDown
import androidx.compose.foundation.gestures.calculateCentroid
import androidx.compose.foundation.gestures.calculatePan
import androidx.compose.foundation.gestures.calculateZoom
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.FilterChip
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.runtime.withFrameNanos
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.drawscope.drawIntoCanvas
import androidx.compose.ui.graphics.nativeCanvas
import androidx.compose.ui.graphics.toArgb
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.input.pointer.util.VelocityTracker
import androidx.compose.ui.layout.onSizeChanged
import androidx.compose.ui.platform.LocalDensity
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import java.math.BigDecimal
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.Locale
import kotlin.math.abs
import kotlin.math.exp

private data class PlotColors(val grid: Int, val text: Int, val up: Int, val down: Int, val average: Int, val area: Int)
private data class PlotOptions(val style: ChartStyle, val volume: Boolean, val sma: Boolean, val ema: Boolean, val reference: Boolean)
private data class Viewport(val end: Double? = null, val zoom: Double = 68.0, val offset: Double = 0.0)
private data class PlotFrame(
    val series: ChartSeries, val gaps: List<ChartGap>, val frame: ChartTimeframe, val zone: String,
    val scale: Int, val colors: PlotColors, val options: PlotOptions, val viewport: Viewport,
    val selected: Double?, val density: Float,
)

private fun decimal(value: Long, scale: Int) = BigDecimal.valueOf(value, scale).toPlainString()
private fun PlotFrame.right(): Double = viewport.end ?: (series.bars.last().until.chartSeconds() + frame.seconds * 2.0)
private fun PlotFrame.span() = frame.seconds * viewport.zoom

private class Plot {
    private val paint = Paint(Paint.ANTI_ALIAS_FLAG)
    private val line = Path()
    private val area = Path()
    private val display = ArrayList<DisplayBar>(192)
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
            previous.options.volume == p.options.volume && w == width && h == height) return
        geometry = p
        width = w
        height = h
        rightEdge = (w - 69 * p.density).coerceAtLeast(1f)
        volumeEdge = (h - 22 * p.density).coerceAtLeast(18f)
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
        val formatter = DateTimeFormatter.ofPattern(
            if (p.span() < 86400) "HH:mm" else if (p.span() < 32 * 86400) "MMM d" else "MMM yy", Locale.getDefault(),
        ).withZone(ZoneId.of(p.zone))
        for (i in timeLabels.indices) {
            timeLabels[i] = formatter.format(Instant.ofEpochSecond((left + (i + 0.35) * p.span() / 4).toLong()))
        }
        marker = decimal(p.series.bars.last().close, p.scale)
    }

    fun draw(c: Canvas, w: Int, h: Int, p: PlotFrame) {
        if (p.series.bars.isEmpty() || w < 10 || h < 20) return
        prepare(p, w, h)
        val d = p.density
        paint.textSize = 10f * d
        paint.strokeWidth = d
        paint.style = Paint.Style.FILL
        paint.color = p.colors.grid
        c.drawLine(rightEdge, 0f, rightEdge, volumeEdge, paint)
        for (i in priceLabels.indices) {
            val y = 8f + (bottomEdge - 16f) * i / 4
            paint.color = p.colors.grid
            c.drawLine(0f, y, rightEdge, y, paint)
            paint.color = p.colors.text
            c.drawText(priceLabels[i], rightEdge + 5 * d, y.coerceAtLeast(10 * d) + 3 * d, paint)
        }
        for (i in timeLabels.indices) {
            val x = (i + 0.35f) * rightEdge / 4
            paint.color = p.colors.grid
            c.drawLine(x, 0f, x, volumeEdge, paint)
            paint.color = p.colors.text
            c.drawText(timeLabels[i], x, volumeEdge + 15 * d, paint)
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
                c.drawRect(x - width, minOf(open, close), x + width, maxOf(open, close, minOf(open, close) + d), paint)
            }
        }
        if (p.options.sma) indicator(c, p, p.series.zoneIndependentSma, p.colors.average)
        if (p.options.ema) indicator(c, p, p.series.zoneIndependentEma, p.colors.down)
        if (p.options.reference) {
            paint.color = p.colors.text
            val reference = y(elapsed(p.series.bars.last().open, p.series.base))
            c.drawLine(0f, reference, rightEdge, reference, paint)
        }
        val markerY = y(elapsed(p.series.bars.last().close, p.series.base))
        paint.color = p.colors.up
        paint.alpha = 155
        c.drawLine(0f, markerY, rightEdge, markerY, paint)
        p.selected?.let { time ->
            selected(time)?.let {
                val bar = it.candle
                val at = x((bar.from.chartSeconds() + bar.until.chartSeconds()) * .5)
                val atY = y(elapsed(bar.close, p.series.base))
                paint.color = p.colors.text
                c.drawLine(at, 0f, at, volumeEdge, paint)
                c.drawLine(0f, atY, rightEdge, atY, paint)
                c.drawCircle(at, atY, 3 * d, paint)
            }
        }
        c.restore()
        if (markerY in 9f * d..bottomEdge) {
            paint.color = p.colors.up
            paint.alpha = 255
            c.drawText(marker, rightEdge + 5 * d, markerY - 2 * d, paint)
        }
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

    private fun indicator(c: Canvas, p: PlotFrame, values: DoubleArray, color: Int) {
        var connected = false
        line.reset()
        for (i in first until last) {
            if (!values[i].isFinite()) { connected = false; continue }
            val b = p.series.bars[i]
            val x = x((b.from.chartSeconds() + b.until.chartSeconds()) * .5)
            val y = y(values[i])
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

private class ChartView(context: android.content.Context) : View(context) {
    private val plot = Plot()
    private var input: PlotFrame? = null
    fun update(frame: PlotFrame) {
        if (input == frame) return
        input = frame
        postInvalidateOnAnimation()
    }
    override fun onDraw(canvas: Canvas) { input?.let { plot.draw(canvas, width, height, it) } }
}

@Composable
internal fun ChartPanel(controller: ChartSession) {
    val state by controller.values.collectAsStateWithLifecycle()
    val identity = state.identity
    val history = remember(state.history) { ChartSeries(state.history, emptyList()) }
    val series = remember(history, state.overlay) {
        if (state.overlay.isEmpty()) history else ChartSeries(state.history, state.overlay, history)
    }
    var style by rememberSaveable { mutableStateOf(ChartStyle.Candle) }
    var native by rememberSaveable { mutableStateOf(false) }
    var volume by rememberSaveable { mutableStateOf(true) }
    var sma by rememberSaveable { mutableStateOf(false) }
    var ema by rememberSaveable { mutableStateOf(false) }
    var reference by rememberSaveable { mutableStateOf(false) }
    var inspect by rememberSaveable { mutableStateOf(false) }
    val defaultViewport = Viewport(zoom = when (state.frame.code) { 13 -> 24.0; 14, 15 -> 8.0; else -> 68.0 })
    var position by remember(identity) { mutableStateOf(defaultViewport) }
    var selection by remember(identity) { mutableStateOf<Double?>(null) }
    var fling by remember(identity) { mutableStateOf(0.0) }
    var plotSize by remember { mutableStateOf(androidx.compose.ui.unit.IntSize.Zero) }

    Surface(Modifier.fillMaxWidth(), shape = RoundedCornerShape(12.dp), color = MaterialTheme.colorScheme.surface) {
        Column(Modifier.padding(12.dp)) {
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text("Chart", style = MaterialTheme.typography.titleMedium)
                if (identity != null) Text(if (state.stale) "Live data stale" else "Synthetic trades", style = MaterialTheme.typography.labelSmall)
            }
            if (state.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
            if (state.error != null) {
                Text(state.error.orEmpty(), color = MaterialTheme.colorScheme.error)
                TextButton(controller::refresh) { Text("Retry history") }
            }
            if (identity == null) {
                if (!state.loading && state.error == null) Text("History unavailable")
                return@Column
            }
            LazyRow(horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                items(ChartTimeframe.candidates.filter { it.code in state.frames }, key = { it.code }) {
                    FilterChip(state.frame == it, { controller.select(it) }, { Text(it.label) })
                }
            }
            LazyRow(horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                items(ChartStyle.entries) { choice ->
                    FilterChip(style == choice, { style = choice }, { Text(choice.name) })
                }
                item { FilterChip(volume, { volume = !volume }, { Text("Volume") }) }
                item { FilterChip(sma, { sma = !sma }, { Text("SMA 9") }) }
                item { FilterChip(ema, { ema = !ema }, { Text("EMA 9") }) }
                item { FilterChip(reference, { reference = !reference }, { Text("Open reference") }) }
            }
            if (series.bars.isEmpty()) {
                Text(if (state.loading) "Retrieving candles" else "No candle editions in this interval")
            } else {
                val density = LocalDensity.current.density
                val colors = MaterialTheme.colorScheme
                val options = PlotOptions(style, volume, sma, ema, reference)
                val current = PlotFrame(series, state.gaps, state.frame, state.timezone, identity.priceScale,
                    PlotColors(colors.outline.toArgb(), colors.onSurfaceVariant.toArgb(), colors.primary.toArgb(),
                        colors.error.toArgb(), colors.tertiary.toArgb(), colors.primary.copy(alpha = .20f).toArgb()),
                    options, position, selection, density)
                val latest by androidx.compose.runtime.rememberUpdatedState(current)

                fun bound(end: Double, zoom: Double, input: PlotFrame): Double {
                    val left = input.series.starts.first() + input.frame.seconds * zoom * 0.08
                    val right = input.series.bars.last().until.chartSeconds() + input.frame.seconds * 5
                    return end.coerceIn(left.coerceAtMost(right), right)
                }

                LaunchedEffect(fling, identity) {
                    if (abs(fling) < 1.0) return@LaunchedEffect
                    var speed = fling
                    var prev = withFrameNanos { it }
                    repeat(52) {
                        val now = withFrameNanos { it }
                        val dt = ((now - prev) / 1e9).coerceAtMost(.030)
                        val f = latest
                        val right = bound(f.right() - speed * dt, position.zoom, f)
                        if (right == position.end || abs(speed) < f.frame.seconds) return@LaunchedEffect
                        position = position.copy(end = right)
                        speed *= exp(-6 * dt)
                        prev = now
                    }
                }
                LaunchedEffect(position.end, position.zoom, state.more) {
                    if (state.more && position.end?.let { it - current.span() < series.starts.first() + current.span() * .15 } == true) {
                        controller.older()
                    }
                }
                val area = Modifier.fillMaxWidth().height(265.dp).testTag("financial-chart")
                    .onSizeChanged { plotSize = it }
                    .semantics { contentDescription = "Financial chart" }
                    .pointerInput(identity, inspect) {
                        awaitEachGesture {
                            val down = awaitFirstDown(requireUnconsumed = false)
                            fling = 0.0
                            val tracker = VelocityTracker()
                            val width = (size.width - 69 * density).coerceAtLeast(1f)
                            val verticalAxis = down.position.x > width
                            val timeAxis = down.position.y > size.height - 22 * density
                            var moved = false
                            var horizontal = inspect || verticalAxis || timeAxis
                            var travel = 0f
                            var finalX = down.position.x
                            var firstTime = true
                            do {
                                val event = awaitPointerEvent()
                                val active = event.changes.firstOrNull { it.pressed } ?: break
                                if (active.isConsumed) break
                                val delta = event.calculatePan()
                                val factor = event.calculateZoom()
                                val center = event.calculateCentroid()
                                val multi = event.changes.count { it.pressed } > 1
                                travel += abs(delta.x)
                                horizontal = horizontal || multi || travel > viewConfiguration.touchSlop
                                finalX = active.position.x
                                tracker.addPosition(active.uptimeMillis, active.position)
                                val f = latest.copy(viewport = position)
                                if (horizontal) {
                                    val anchor = (center.x / width).toDouble().coerceIn(0.0, 1.0)
                                    if (inspect && !multi && !verticalAxis && !timeAxis) {
                                        selection = f.right() - (1 - anchor) * f.span()
                                    } else if (verticalAxis) {
                                        position = position.copy(offset = (position.offset + delta.y / size.height).coerceIn(-2.0, 2.0))
                                    } else {
                                        val zoom = (position.zoom / if (timeAxis && !multi) exp(delta.x * .006) else factor.toDouble()).coerceIn(8.0, 1100.0)
                                        val right = zoomRight(f.right(), f.span(), zoom * f.frame.seconds,
                                            anchor, if (timeAxis) 0.0 else delta.x / width * f.span())
                                        position = position.copy(end = bound(right, zoom, f), zoom = zoom)
                                    }
                                    event.changes.forEach { it.consume() }
                                    moved = moved || !firstTime
                                }
                                firstTime = false
                            } while (event.changes.any { it.pressed })
                            if (!moved && !verticalAxis && !timeAxis) {
                                val f = latest
                                selection = if (selection != null) null else f.right() -
                                    (1.0 - (finalX / width).coerceIn(0f, 1f)) * f.span()
                            } else if (horizontal && !inspect && !timeAxis && !verticalAxis) {
                                val velocity = tracker.calculateVelocity().x
                                if (abs(velocity) > 110f) fling = (velocity / width) * latest.span()
                            }
                        }
                    }
                val plot = remember { Plot() }
                if (native) AndroidView(factory = ::ChartView, modifier = area, update = { it.update(current) })
                else ComposeCanvas(area) { drawIntoCanvas { plot.draw(it.nativeCanvas, size.width.toInt(), size.height.toInt(), current) } }

                val inspected = selection?.let { plot.inspect(current, it, plotSize.width, plotSize.height) }
                if (inspected != null) {
                    val chosen = inspected.candle
                    val label = DateTimeFormatter.ofPattern("MMM d HH:mm z").withZone(ZoneId.of(state.timezone)).format(chosen.from)
                    val interval = if (inspected.count == 1) "Exact source candle" else "Display interval · ${inspected.count} candles"
                    Text("$label · $interval", style = MaterialTheme.typography.labelMedium)
                    Text("O ${decimal(chosen.open, identity.priceScale)}  H ${decimal(chosen.high, identity.priceScale)}" +
                        "  L ${decimal(chosen.low, identity.priceScale)}  C ${decimal(chosen.close, identity.priceScale)}",
                        style = MaterialTheme.typography.labelSmall)
                    val status = when (chosen.phase) { 1 -> "Active"; 2 -> "Provisional"; else -> "Final" }
                    Text("Volume ${exactChartValue(chosen.volume, identity.quantityScale)} · $status" +
                        if (chosen.quality and 1 != 0) "" else " · Incomplete", style = MaterialTheme.typography.labelSmall)
                } else if (selection != null) {
                    Text("No candle at selection", style = MaterialTheme.typography.labelSmall)
                }
                Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                    TextButton({ position = defaultViewport; selection = null; fling = 0.0 }) { Text("Latest") }
                    TextButton({ inspect = !inspect; if (!inspect) selection = null }) { Text(if (inspect) "Pan" else "Crosshair") }
                    TextButton({ native = !native }) { Text(if (native) "View" else "Canvas") }
                }
            }
            if (state.more) TextButton(controller::older, enabled = !state.loading) { Text("Load older") }
            if (state.gaps.isNotEmpty()) Text("History has reported gaps", style = MaterialTheme.typography.labelSmall)
            Text("${state.timezone} · Trades", style = MaterialTheme.typography.labelSmall)
        }
    }
}
