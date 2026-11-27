package dev.parity.mobile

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
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.mutableDoubleStateOf
import androidx.compose.runtime.mutableIntStateOf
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
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.CustomAccessibilityAction
import androidx.compose.ui.semantics.customActions
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import kotlin.math.abs
import kotlin.math.exp

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.padding
import androidx.compose.runtime.saveable.listSaver
import androidx.compose.ui.Alignment
import androidx.compose.ui.unit.Dp

@Composable
internal fun ChartPanel(
    controller: ChartSession, trading: List<TradeMarker> = emptyList(), height: Dp = 300.dp,
    fullscreen: Boolean = false, short: Boolean = false, expand: () -> Unit = {},
) {
    val state by controller.values.collectAsStateWithLifecycle()
    val identity = state.identity
    val palette = LocalParityColors.current
    val reduceMotion = LocalReduceMotion.current
    val history = remember(state.history) { ChartSeries(state.history, emptyList()) }
    val series = remember(history, state.overlay) {
        if (state.overlay.isEmpty()) history else ChartSeries(state.history, state.overlay, history)
    }
    var style by rememberSaveable { mutableStateOf(ChartStyle.Candle) }
    var volume by rememberSaveable { mutableStateOf(true) }
    var sma by rememberSaveable { mutableStateOf(false) }
    var ema by rememberSaveable { mutableStateOf(false) }
    var reference by rememberSaveable { mutableStateOf(false) }
    var inspect by rememberSaveable { mutableStateOf(false) }
    var controls by rememberSaveable { mutableStateOf(false) }
    var preferredFrame by rememberSaveable { mutableIntStateOf(state.frame.code) }
    LaunchedEffect(identity, preferredFrame) {
        if (identity != null && preferredFrame in state.frames && preferredFrame != state.frame.code) {
            ChartTimeframe.candidates.firstOrNull { it.code == preferredFrame }?.let(controller::select)
        }
    }
    val defaultViewport = Viewport(zoom = when (state.frame.code) { 13 -> 24.0; 14, 15 -> 8.0; else -> 68.0 })
    var position by rememberSaveable(preferredFrame, stateSaver = ViewportSaver) { mutableStateOf(defaultViewport) }
    val selection = remember(identity) { mutableStateOf<Double?>(null) }
    var fling by remember(identity) { mutableDoubleStateOf(0.0) }
    var plotSize by remember { mutableStateOf(androidx.compose.ui.unit.IntSize.Zero) }

    Column(Modifier.fillMaxWidth()) {
        Row(Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(4.dp)) {
            Text("Chart", Modifier.weight(1f).padding(start = 8.dp), style = MaterialTheme.typography.titleMedium)
            if (identity != null) {
                if (state.stale) StateLabel("Live data stale", palette.caution)
                else if (!short) StateLabel("Synthetic trades", palette.quiet)
            }
            Tool(Glyph.More, "Chart controls", { controls = !controls }, enabled = identity != null)
            Tool(if (fullscreen) Glyph.Shrink else Glyph.Expand, if (fullscreen) "Exit full chart" else "Full chart", expand,
                enabled = identity != null)
        }
        Rule()
        if (state.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
        if (state.error != null) Notice("History unavailable", state.error.orEmpty(), controller::refresh)
        if (identity == null) {
            if (!state.loading && state.error == null) Text("History unavailable", Modifier.padding(12.dp))
            return@Column
        }
        val timeframes = remember(state.frames) { ChartTimeframe.candidates.filter { it.code in state.frames } }
        LazyRow(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
            items(timeframes, key = { it.code }) { frame ->
                Segment(frame.label, state.frame == frame, { preferredFrame = frame.code; controller.select(frame) })
            }
        }
        if (controls) {
            LazyRow(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                items(ChartStyle.entries) { choice -> Segment(choice.name, style == choice, { style = choice }) }
                item { Segment("Volume", volume, { volume = !volume }) }
                item { Segment("SMA 9", sma, { sma = !sma }) }
                item { Segment("EMA 9", ema, { ema = !ema }) }
                item { Segment("Open reference", reference, { reference = !reference }) }
            }
        }
        if (series.bars.isEmpty()) {
            Text(if (state.loading) "Retrieving candles" else "No candles in this interval", Modifier.padding(12.dp))
        } else {
            val metrics = LocalDensity.current
            val density = metrics.density
            val colors = remember(palette) { PlotColors(palette.divider.toArgb(), palette.quiet.toArgb(), palette.positive.toArgb(),
                palette.negative.toArgb(), palette.caution.toArgb(), palette.ink.copy(alpha = .10f).toArgb()) }
            val options = remember(style, volume, sma, ema, reference) { PlotOptions(style, volume, sma, ema, reference) }
            val current = PlotFrame(series, state.gaps, state.frame, state.timezone, identity.priceScale,
                colors, options, position, density, axisScale = metrics.fontScale.coerceIn(1f, 1.6f), editorial = true)
            val latest by androidx.compose.runtime.rememberUpdatedState(current)
            val markers = remember(trading, identity.priceScale) { trading.mapNotNull { it.plot(identity.priceScale) } }

            fun bound(end: Double, zoom: Double, input: PlotFrame): Double {
                val left = input.series.startAt(0) + input.frame.seconds * zoom * 0.08
                val right = input.series.bars.last().until.chartSeconds() + input.frame.seconds * 5
                return end.coerceIn(left.coerceAtMost(right), right)
            }

            LaunchedEffect(fling, identity, reduceMotion) {
                if (reduceMotion || abs(fling) < 1.0) return@LaunchedEffect
                var speed = fling
                val started = withFrameNanos { it }
                var prev = started
                while (true) {
                    val now = withFrameNanos { it }
                    if (now - started >= 900_000_000L || now - prev > 180_000_000L) break
                    val dt = (now - prev) / 1e9
                    val decay = exp(-6 * dt)
                    val f = latest
                    val right = bound(f.right() - speed * (1 - decay) / 6, position.zoom, f)
                    if (right == position.end || abs(speed) < f.frame.seconds) return@LaunchedEffect
                    position = position.copy(end = right)
                    speed *= decay
                    prev = now
                }
            }
            LaunchedEffect(position.end, position.zoom, state.more) {
                if (state.more && position.end?.let { it - current.span() < series.startAt(0) + current.span() * .15 } == true) {
                    controller.older()
                }
            }
            fun inspectAdjacent(direction: Int): Boolean {
                val index = selection.value?.let { series.lower(it) } ?: series.bars.lastIndex
                val next = (index + direction).coerceIn(series.bars.indices)
                val stamp = series.startAt(next)
                selection.value = stamp
                if (stamp < current.right() - current.span() || stamp > current.right()) {
                    position = position.copy(end = bound(stamp + current.span() * .5, position.zoom, current))
                }
                return true
            }
            val area = Modifier.fillMaxWidth().height(height).background(palette.surface).testTag("financial-chart")
                .onSizeChanged { plotSize = it }
                .semantics {
                    contentDescription = "Financial chart"
                    customActions = listOf(
                        CustomAccessibilityAction("Inspect previous candle") { inspectAdjacent(-1) },
                        CustomAccessibilityAction("Inspect next candle") { inspectAdjacent(1) },
                    )
                }
                .pointerInput(identity, inspect, reduceMotion) {
                    awaitEachGesture {
                        val down = awaitFirstDown(requireUnconsumed = false)
                        fling = 0.0
                        val tracker = VelocityTracker()
                        val width = latest.plotWidth(size.width)
                        val verticalAxis = down.position.x > width
                        val timeAxis = down.position.y > size.height - latest.timeGutter()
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
                                    selection.value = f.right() - (1 - anchor) * f.span()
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
                            selection.value = if (selection.value != null) null else f.right() -
                                (1.0 - (finalX / width).coerceIn(0f, 1f)) * f.span()
                        } else if (!reduceMotion && horizontal && !inspect && !timeAxis && !verticalAxis) {
                            val velocity = tracker.calculateVelocity().x
                            if (abs(velocity) > 110f) fling = (velocity / width) * latest.span()
                        }
                    }
                }
            val resources = LocalContext.current.resources
            val plot = remember(resources) { Plot(resources.getFont(R.font.ibm_plex_mono)) }
            ComposeCanvas(area) {
                drawIntoCanvas { plot.draw(it.nativeCanvas, size.width.toInt(), size.height.toInt(), current, selection.value, markers) }
            }
            ChartLegend(plot, current, plotSize, selection, identity.quantityScale, valueStyle = Financial)
            LazyRow(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                item { ActionLabel("Latest", { position = defaultViewport; selection.value = null; fling = 0.0 }) }
                item { Segment("Crosshair", inspect, { inspect = !inspect; if (!inspect) selection.value = null }) }
                if (state.more) item { ActionLabel("Load older", controller::older, enabled = !state.loading) }
            }
        }
        Rule()
        if (state.gaps.isNotEmpty()) StateLabel("History has reported gaps", palette.caution, Modifier.padding(top = 8.dp))
        if (state.overlay.any { it.bar == null || it.bar.quality and 2 != 0 }) {
            StateLabel("Revised candle data", palette.caution, Modifier.padding(top = 4.dp))
        }
        Text("${state.timezone} · Trades", Modifier.padding(vertical = 8.dp), color = palette.quiet, style = MaterialTheme.typography.labelSmall)
    }
}

private val ViewportSaver = listSaver<Viewport, Double>(
    save = { listOf(it.end ?: Double.NaN, it.zoom, it.offset) },
    restore = { Viewport(it[0].takeUnless(Double::isNaN), it[1], it[2]) },
)
