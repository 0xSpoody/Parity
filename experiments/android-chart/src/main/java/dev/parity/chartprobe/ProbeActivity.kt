package dev.parity.chartprobe

import android.graphics.Canvas as AndroidCanvas
import android.graphics.Color
import android.graphics.Paint
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.util.Log
import android.view.Choreographer
import android.view.FrameMetrics
import android.view.View
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.drawscope.drawIntoCanvas
import androidx.compose.ui.graphics.nativeCanvas

private const val TAG = "ParityChartProbe"

/** The financial inputs and paint commands are shared by both hosts. */
class ProbeActivity : ComponentActivity() {
    private val clock = mutableIntStateOf(0)
    private lateinit var chart: FixtureChart
    private var view: View? = null
    private var mode = "view"
    private var tick = 0
    private var stride = 1
    private var measured = 0
    private var firstDrawHardware = false
    private val total = LongArray(360)
    private val draw = LongArray(360)
    private val gpu = LongArray(360)
    private var missed = 0
    private var deadlines = 0
    private var lostSamples = 0
    private var renderCalls = 0

    private val metrics = android.view.Window.OnFrameMetricsAvailableListener { _, frame, dropped ->
        if (tick in 61..300 && measured < total.size) {
            val duration = frame.getMetric(FrameMetrics.TOTAL_DURATION)
            if (duration > 0) {
                total[measured] = duration
                draw[measured] = frame.getMetric(FrameMetrics.DRAW_DURATION)
                if (Build.VERSION.SDK_INT >= 31) {
                    gpu[measured] = frame.getMetric(FrameMetrics.GPU_DURATION)
                    val deadline = frame.getMetric(FrameMetrics.DEADLINE)
                    if (deadline > 0) {
                        deadlines++
                        if (duration > deadline) missed++
                    }
                }
                lostSamples += dropped
                measured++
            }
        }
    }

    private val callback = object : Choreographer.FrameCallback {
        override fun doFrame(frameTimeNanos: Long) {
            if (tick < 301) {
                tick++
                if (tick % stride == 0) {
                    clock.intValue = tick
                    view?.invalidate()
                }
                Choreographer.getInstance().postFrameCallback(this)
                return
            }
            fun stats(values: LongArray): String {
                val sorted = values.take(measured).filter { it >= 0 }.sorted()
                if (sorted.isEmpty()) return "unavailable"
                return listOf(50, 95, 99).joinToString("/") { percentile ->
                    sorted[(sorted.size * percentile + 99) / 100 - 1].toString()
                }
            }
            Log.i(TAG, "mode=$mode rows=${chart.visible} stride=$stride n=$measured total_ns=${stats(total)} " +
                "draw_ns=${stats(draw)} gpu_ns=${if (Build.VERSION.SDK_INT >= 31) stats(gpu) else "unavailable"} " +
                "missed=$missed deadlines=$deadlines lost_callbacks=$lostSamples render_calls=$renderCalls " +
                "hardware=$firstDrawHardware refresh=${getSystemService(android.hardware.display.DisplayManager::class.java).getDisplay(0).refreshRate}")
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        mode = if (intent.getStringExtra("host") == "compose") "compose" else "view"
        stride = if (intent.getIntExtra("stride", 1) == 2) 2 else 1
        val rows = intent.getIntExtra("rows", 500)
        chart = FixtureChart(if (rows in intArrayOf(250, 500, 1000)) rows else 500)
        chart.verify()
        if (mode == "compose") {
            setContent {
                Canvas(Modifier.fillMaxSize()) {
                    val frame = clock.intValue
                    drawIntoCanvas { present(it.nativeCanvas, size.width, size.height, frame) }
                }
            }
        } else {
            view = object : View(this) {
                override fun onDraw(canvas: AndroidCanvas) = present(canvas, width.toFloat(), height.toFloat(), tick)
            }
            setContentView(view)
        }
        if (!intent.getBooleanExtra("still", false)) {
            window.addOnFrameMetricsAvailableListener(metrics, Handler(Looper.getMainLooper()))
            Choreographer.getInstance().postFrameCallback(callback)
        }
    }

    private fun present(canvas: AndroidCanvas, width: Float, height: Float, frame: Int) {
        firstDrawHardware = canvas.isHardwareAccelerated
        renderCalls++
        chart.draw(canvas, width, height, frame)
    }

    override fun onDestroy() {
        Choreographer.getInstance().removeFrameCallback(callback)
        if (!intent.getBooleanExtra("still", false)) window.removeOnFrameMetricsAvailableListener(metrics)
        super.onDestroy()
    }
}

private class FixtureChart(val visible: Int) {
    private data class Bar(val open: Long, val high: Long, val low: Long, val close: Long, val volume: Long)
    private val origin = 9_007_199_254_740_992L
    private val bars = Array(1600) { i ->
        if (i % 71 == 39) null else {
            val open = origin + ((i * 31L) % 410) - 205
            val close = open + i % 83 - 41
            Bar(open, maxOf(open, close) + i % 65 + 9, minOf(open, close) - i % 35 - 11, close, 600 + i * 31L % 4100)
        }
    }
    private val paint = Paint(Paint.ANTI_ALIAS_FLAG)
    private val prices = Array(5) { (origin + (2 - it) * 175).toString() }
    private val times = arrayOf("09:15", "10:00", "10:45", "11:30", "12:15")
    private val priceMarker = (origin + 120).toString()

    fun verify() {
        check(bars[39] == null && bars[0]!!.open - origin == -205L)
        check(origin.toDouble() == (origin + 1).toDouble())
        check((origin - origin).toFloat() != (origin + 1 - origin).toFloat())
        check(bars.filterNotNull().all { it.low <= minOf(it.open, it.close) && it.high >= maxOf(it.open, it.close) && it.volume > 0 })
    }

    fun draw(canvas: AndroidCanvas, width: Float, height: Float, frame: Int) {
        if (width < 250f || height < 250f) return
        val right = width * 0.81f
        val top = height * 0.1f
        val bottom = height * 0.65f
        val volumeBottom = height * 0.80f
        fun y(value: Long) = (top + (350L - (value - origin)).toFloat() * ((bottom - top) / 700f))
        canvas.drawColor(0xff111720.toInt())
        paint.strokeWidth = 1.25f
        paint.textSize = width * 0.018f
        for (i in prices.indices) {
            val gridY = y(origin + (2 - i) * 175)
            val gridX = right * i / 4f
            paint.color = 0xff344452.toInt()
            canvas.drawLine(0f, gridY, right, gridY, paint)
            canvas.drawLine(gridX, top, gridX, volumeBottom, paint)
            paint.color = Color.LTGRAY
            canvas.drawText(prices[i], right + 6, gridY, paint)
            canvas.drawText(times[i], gridX + 4, volumeBottom + 33f, paint)
        }
        val step = right / visible
        val from = frame / 3
        var previous: Float? = null
        for (i in 0 until visible) {
            val bar = bars[i + from]
            if (bar == null) {
                previous = null
                continue
            }
            val x = step * (i + 0.5f)
            val open = y(bar.open)
            // One active sample moves and one earlier sample changes edition.
            val close = y(bar.close + if (i == visible - 1 || i == visible / 3) frame % 17 - 8 else 0)
            val wickHigh = minOf(y(bar.high), close)
            val wickLow = maxOf(y(bar.low), close)
            paint.color = if (close <= open) 0xff67d6ad.toInt() else 0xffed8593.toInt()
            canvas.drawLine(x, wickHigh, x, wickLow, paint)
            canvas.drawRect(x - step * 0.30f, minOf(open, close), x + step * 0.30f, maxOf(open, close) + 1, paint)
            val volume = (volumeBottom - bottom) * bar.volume / 4700f
            canvas.drawRect(x - step * 0.31f, volumeBottom - volume, x + step * 0.31f, volumeBottom, paint)
            paint.color = 0xff93aaff.toInt()
            previous?.let { canvas.drawLine(x - step, it, x, close, paint) }
            previous = close
        }
        paint.color = Color.LTGRAY
        val crossX = (0.40f + (frame % 120) / 600f) * right
        canvas.drawLine(crossX, top, crossX, volumeBottom, paint)
        canvas.drawLine(0f, y(origin + 120), right, y(origin + 120), paint)
        canvas.drawText(priceMarker, right + 6, y(origin + 120), paint)
    }
}
