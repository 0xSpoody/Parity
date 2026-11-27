package dev.parity.chartelite

import android.os.Bundle
import android.os.Debug
import android.os.Handler
import android.os.HandlerThread
import android.util.Log
import android.view.Choreographer
import android.view.FrameMetrics
import android.view.Window
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.drawscope.drawIntoCanvas
import androidx.compose.ui.graphics.nativeCanvas
import androidx.compose.ui.layout.onSizeChanged
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.unit.IntSize
import androidx.compose.ui.unit.dp
import androidx.compose.ui.viewinterop.AndroidView
import dev.parity.mobile.*
import java.math.BigInteger
import java.time.Instant
import kotlin.math.cos
import kotlin.math.roundToInt
import kotlin.math.sin

internal const val TAG = "ParityElite"
internal val FIRST: Instant = Instant.parse("2025-01-01T00:00:00Z")
internal const val PAGE = 128
internal val COLORS = PlotColors(0xff2c4053.toInt(), 0xffa9bdd0.toInt(), 0xff9debc5.toInt(),
    0xffffa9af.toInt(), 0xff85b7fa.toInt(), 0x339debc5)
internal val OPTIONS = PlotOptions(ChartStyle.Candle, volume = true, sma = true, ema = true, reference = false)

internal fun historyBar(i: Int): ChartBar {
    val at = FIRST.plusSeconds(60L * i)
    val base = 10_000L + Math.floorMod(i, 997) + Math.floorMod(i * 17, 177) - 88
    return ChartBar(at, at.plusSeconds(60), 1 + i / 1440, at.atOffset(java.time.ZoneOffset.UTC).toLocalDate(),
        base, base + 28, base - 24, base + Math.floorMod(i, 23) - 11,
        BigInteger.valueOf(200L + Math.floorMod(889L * i, 5000L)), true, 3, 1, false, true)
}

internal fun frame(series: ChartSeries, right: Double, span: Double, density: Float): PlotFrame =
    PlotFrame(series, emptyList(), ChartTimeframe.initial, "Etc/UTC", 0, COLORS, OPTIONS,
        Viewport(end = FIRST.epochSecond + (right + .5) * 60, zoom = span), density)

class EliteActivity : ComponentActivity() {
    private val exact = Plot()
    private val painter = Plot()
    private val selection = mutableStateOf<Double?>(null)
    private var input by mutableStateOf<PlotFrame?>(null)
    private var plotSize by mutableStateOf(IntSize.Zero)
    private var web: TradingViewTrial? = null
    private var initStart = 0L
    private var initial = 0L
    private var drawId = 0
    private var nextDraw = 0L
    private var drawSubmitted = 0L
    private var sampled = 0
    private var measuring = false
    private var finished = false
    private val captureThread = HandlerThread("Parity FrameMetrics")
    @Volatile private var windowStart = Long.MAX_VALUE
    @Volatile private var windowEnd = 0L
    private lateinit var listener: Window.OnFrameMetricsAvailableListener

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        initStart = System.nanoTime()
        val requestedHz = intent.getIntExtra("refresh", 0)
        val active = display?.mode
        val selectedMode = display?.supportedModes?.firstOrNull {
            active != null && it.physicalWidth == active.physicalWidth && it.physicalHeight == active.physicalHeight &&
                kotlin.math.abs(it.refreshRate - requestedHz) < 0.5f
        }
        if (selectedMode != null) window.attributes = window.attributes.apply { preferredDisplayModeId = selectedMode.modeId }
        val rows = intent.getIntExtra("rows", 1000).also { require(it in 1000..100_000) }
        val rate = intent.getIntExtra("rate", 0).also { require(it in listOf(0, 10, 100, 1000)) }
        val duration = intent.getIntExtra("duration", 5000).also { require(it in 5000..60_000) }
        val scenario = intent.getStringExtra("work") ?: "mixed"
        require(scenario in listOf("static", "crosshair", "mixed"))
        val trading = intent.getStringExtra("engine") == "tradingview"
        val source = List(rows + PAGE, ::historyBar)
        val tradingMarkers = if (!trading && intent.getBooleanExtra("order_markers", false)) {
            val at = source.lastIndex - 30
            val candle = source[at]
            listOf(
                PlotMarker(candle.close - 10, "Limit ${candle.close - 10}", null, false),
                PlotMarker(candle.close + 15, "Stop trigger ${candle.close + 15}", null, true),
                PlotMarker(candle.open, "Buy fill", candle.from.chartSeconds() + 30.0, false),
            )
        } else emptyList()
        val density = resources.displayMetrics.density
        var history: List<ChartBar> = source.subList(PAGE, source.size)
        var baseline = ChartSeries(history, emptyList())
        val initialSeries = baseline
        var latestSeries = baseline
        input = frame(baseline, rows + PAGE + 1.0, 95.0, density)
        if (trading) web = TradingViewTrial(this)
        captureThread.start()
        listener = Window.OnFrameMetricsAvailableListener { _, metrics, missedCallbacks ->
            val ts = metrics.getMetric(FrameMetrics.INTENDED_VSYNC_TIMESTAMP)
            if (ts in windowStart..windowEnd) {
                Log.i(TAG, "FRAME,$ts,${metrics.getMetric(FrameMetrics.TOTAL_DURATION)},${metrics.getMetric(FrameMetrics.GPU_DURATION)}," +
                    "${metrics.getMetric(FrameMetrics.DEADLINE)},${metrics.getMetric(FrameMetrics.INPUT_HANDLING_DURATION)}," +
                    "${metrics.getMetric(FrameMetrics.LAYOUT_MEASURE_DURATION)},${metrics.getMetric(FrameMetrics.DRAW_DURATION)},$missedCallbacks")
            }
        }
        window.addOnFrameMetricsAvailableListener(listener, Handler(captureThread.looper))

        fun start() {
            if (initial != 0L) return
            initial = System.nanoTime()
            Log.i(TAG, "READY,${initial - initStart}")
            Handler(mainLooper).postDelayed({
                if (isDestroyed) return@postDelayed
                val stats = Debug.getRuntimeStats()
                val start = System.nanoTime()
                windowStart = start
                windowEnd = start + (duration + 250L) * 1_000_000L
                var offers = 0
                var coalesced = 0
                var publications = 0
                var pageInserted = false
                var last = history.last()
                measuring = true
                Log.i(TAG, "START,$start,$rows,$rate,$scenario,${display?.mode?.refreshRate},$requestedHz")
                val choreographer = Choreographer.getInstance()
                val callback = object : Choreographer.FrameCallback {
                    override fun doFrame(vsync: Long) {
                        if (isDestroyed) return
                        val elapsed = ((vsync - start) / 1e6).coerceAtLeast(0.0)
                        if (elapsed >= duration && offers == rate * duration / 1000) {
                            measuring = false
                            val target = rate * duration / 1000
                            Log.i(TAG, "END,$offers,$target,$coalesced,$publications,${last.close},${history.size},$sampled")
                            val after = Debug.getRuntimeStats()
                            for (key in listOf("art.gc.bytes-allocated", "art.gc.gc-count", "art.gc.gc-time",
                                "art.gc.blocking-gc-count", "art.gc.blocking-gc-time")) {
                                val delta = (after[key]?.toLongOrNull() ?: 0) - (stats[key]?.toLongOrNull() ?: 0)
                                Log.i(TAG, "ART,$key,$delta")
                            }
                            Handler(mainLooper).postDelayed({
                                if (isDestroyed) return@postDelayed
                                fun done(verified: Boolean) {
                                    if (!verified) Log.e(TAG, "ERROR,final series close mismatch")
                                    finished = true
                                    Log.i(TAG, "DONE,${if (verified) 1 else 0}")
                                }
                                if (trading) web?.checkTail(history.last().from.epochSecond, last.close, ::done)
                                else done(latestSeries.bars.last().close == last.close)
                            }, 750)
                            return
                        }
                        val begin = System.nanoTime()
                        val target = (elapsed.coerceAtMost(duration.toDouble()) * rate / 1000.0).toInt()
                        val updateCount = target - offers
                        if (updateCount > 0) {
                            // Each offered edit amends the same active candle. The renderer receives its newest state.
                            for (revision in offers + 1..target) {
                                val close = history.last().close + revision % 19 - 9
                                last = last.copy(close = close, volume = last.volume!!.add(BigInteger.ONE))
                            }
                            offers = target
                            coalesced += updateCount - 1
                        }
                        val page = scenario == "mixed" && elapsed >= duration / 2 && !pageInserted
                        if (page) {
                            history = source
                            baseline = ChartSeries(history, emptyList())
                            pageInserted = true
                        }
                        if (updateCount > 0 || page) {
                            latestSeries = if (offers == 0) baseline else
                                ChartSeries(history, listOf(ChartEdition(last.from, offers.toULong(), null, last)), baseline)
                            publications++
                        }
                        val wave = elapsed * Math.PI * 2 / 1700.0
                        // Symmetric zoom around a panning center. No OS touch timestamps are implied.
                        // Keep the matched workload below native display binning at 1080 px and 3x density.
                        val span = if (scenario == "mixed") 82.0 + 12.0 * sin(wave) else 95.0
                        val right = rows + PAGE + 1.0 - if (scenario == "mixed") 25.0 * (1 - cos(wave)) - (span - 82) * .5 else 0.0
                        val cross = if (scenario == "static") null else
                            (right - (span * (.50 + sin(wave * 1.7) * .32))).roundToInt()
                        val draw = scenario != "static" || updateCount > 0 || page
                        if (draw) {
                            selection.value = cross?.let { FIRST.epochSecond + it * 60.0 + 30.0 }
                            if (page || scenario == "mixed" || updateCount > 0) input = frame(latestSeries, right, span, density)
                            if (trading) web?.publish(latestSeries, right, span, cross, scenario == "mixed",
                                updateCount > 0, page, begin)
                            else {
                                nextDraw++
                                drawSubmitted = begin
                            }
                        }
                        val spent = System.nanoTime() - begin
                        if (draw) Log.i(TAG, "DISPATCH,$spent,$updateCount,${if (page) 1 else 0}")
                        choreographer.postFrameCallback(this)
                    }
                }
                choreographer.postFrameCallback(callback)
            }, 1200)
        }

        if (trading) web?.initialize(initialSeries, ::start)
        setContent {
            MaterialTheme(colorScheme = darkColorScheme()) {
                Column(Modifier.background(Color(0xff142333)).padding(top = 22.dp)) {
                    val surface = Modifier.fillMaxWidth().height(265.dp).onSizeChanged { plotSize = it }
                    if (trading) AndroidView(factory = { requireNotNull(web).view }, modifier = surface)
                    else Canvas(surface) {
                        val current = input ?: return@Canvas
                        drawIntoCanvas {
                            painter.draw(it.nativeCanvas, size.width.toInt(), size.height.toInt(), current, selection.value, tradingMarkers)
                            if (measuring && nextDraw.toInt() != drawId) {
                                drawId = nextDraw.toInt()
                                sampled++
                                Log.i(TAG, "VISIBLE,${System.nanoTime() - drawSubmitted}")
                            }
                        }
                        if (!measuring && initial == 0L && !finished) Handler(mainLooper).post { start() }
                    }
                    input?.let { ChartLegend(exact, it, plotSize, selection, 0) }
                    if (trading) {
                        val uri = LocalUriHandler.current
                        Text("Lightweight Charts™ by TradingView", Modifier.padding(8.dp)
                            .clickable { uri.openUri("https://www.tradingview.com/") },
                            style = MaterialTheme.typography.labelSmall)
                    }
                }
            }
        }
    }

    override fun onDestroy() {
        if (::listener.isInitialized) window.removeOnFrameMetricsAvailableListener(listener)
        captureThread.quitSafely()
        web?.destroy()
        super.onDestroy()
    }
}
