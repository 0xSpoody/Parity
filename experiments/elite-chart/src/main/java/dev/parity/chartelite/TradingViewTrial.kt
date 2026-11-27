package dev.parity.chartelite

import android.content.Context
import android.util.Log
import android.webkit.WebView
import com.tradingview.lightweightcharts.api.chart.models.color.toIntColor
import com.tradingview.lightweightcharts.api.chart.models.color.surface.SolidColor
import com.tradingview.lightweightcharts.api.interfaces.SeriesApi
import com.tradingview.lightweightcharts.api.interfaces.dataByIndex
import com.tradingview.lightweightcharts.api.options.models.*
import com.tradingview.lightweightcharts.api.series.models.*
import com.tradingview.lightweightcharts.view.ChartsView
import dev.parity.mobile.ChartBar
import dev.parity.mobile.ChartSeries

internal class TradingViewTrial(context: Context) {
    val view = ChartsView(context)
    private val web get() = view.getChildAt(0) as WebView
    private val api get() = view.api
    private lateinit var candles: SeriesApi
    private lateinit var volume: SeriesApi
    private lateinit var sma: SeriesApi
    private lateinit var ema: SeriesApi
    private var floor = PAGE
    private var size = 0
    private var commands = 0
    private var sampling = false
    private var started = false
    private var firstBar: ChartBar? = null
    private var lastBase: ChartBar? = null
    private var tailSma: Float? = null
    private var tailEma: Float? = null

    fun initialize(series: ChartSeries, ready: () -> Unit) {
        view.setOnErrorListener { Log.e(TAG, "ERROR,TradingView ${it.message}") }
        view.subscribeOnChartStateChange { state ->
            if (state is ChartsView.State.Error) {
                Log.e(TAG, "ERROR,WebView initialization")
            }
            if (state !is ChartsView.State.Ready || started) return@subscribeOnChartStateChange
            started = true
            Log.i(TAG, "WEB_READY,${System.nanoTime()}")
            api.applyOptions(ChartOptions(
                layout = LayoutOptions(background = SolidColor(0xff142333.toInt().toIntColor()),
                    textColor = COLORS.text.toIntColor(), fontSize = 10, attributionLogo = false),
                rightPriceScale = PriceScaleOptions(minimumWidth = 69, scaleMargins = PriceScaleMargins(.10f, .25f)),
                timeScale = TimeScaleOptions(timeVisible = true, secondsVisible = false),
            ))
            api.addCandlestickSeries(CandlestickSeriesOptions(upColor = COLORS.up.toIntColor(), downColor = COLORS.down.toIntColor(),
                wickUpColor = COLORS.up.toIntColor(), wickDownColor = COLORS.down.toIntColor(), borderVisible = false)) { bars ->
                candles = bars
                api.addHistogramSeries(HistogramSeriesOptions(priceScaleId = PriceScaleId("volume"), lastValueVisible = false,
                    priceLineVisible = false)) { histogram ->
                    volume = histogram
                    volume.priceScale().applyOptions(PriceScaleOptions(scaleMargins = PriceScaleMargins(.80f, 0f)))
                    fun line(color: Int) = LineSeriesOptions(color = color.toIntColor(), lastValueVisible = false,
                        priceLineVisible = false, crosshairMarkerVisible = false)
                    api.addLineSeries(line(COLORS.average)) { first ->
                        sma = first
                        api.addLineSeries(line(COLORS.down)) { second ->
                            ema = second
                            whole(series)
                            range(series.bars.size + PAGE + 1.0, 95.0)
                            checkTail(series.bars.last().from.epochSecond, series.bars.last().close) { correct ->
                                if (!correct) {
                                    Log.e(TAG, "ERROR,initial vendor data mismatch")
                                } else {
                                    visual { ready(); measureBridge(0) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    private fun time(bar: ChartBar) = Time.Utc(bar.from.epochSecond)

    // The SDK uses Float even though the browser library uses binary64.
    // Use exact integer tick coordinates in this dataset and reject lossy transfer.
    private fun ticks(value: Long): Float = value.toFloat().also {
        require(value in -(1L shl 24)..(1L shl 24) && it.toLong() == value)
    }

    private fun bar(bar: ChartBar) = CandlestickData(time(bar), ticks(bar.open), ticks(bar.high), ticks(bar.low), ticks(bar.close))

    private fun histogram(bar: ChartBar) = HistogramData(time(bar), ticks(requireNotNull(bar.volume).longValueExact()),
        (if (bar.close >= bar.open) COLORS.up else COLORS.down).toIntColor())

    private fun average(series: ChartSeries, i: Int, values: DoubleArray) =
        if (values[i].isFinite()) LineData(time(series.bars[i]), (series.base + values[i]).toFloat())
        else WhitespaceData(time(series.bars[i]))

    private fun whole(series: ChartSeries) {
        size = series.bars.size
        firstBar = series.bars.first()
        lastBase = series.bars.last()
        setTailAverages(series)
        candles.setData(series.bars.map(::bar))
        volume.setData(series.bars.map(::histogram))
        sma.setData(series.bars.indices.map { average(series, it, series.zoneIndependentSma) })
        ema.setData(series.bars.indices.map { average(series, it, series.zoneIndependentEma) })
    }

    private fun setTailAverages(series: ChartSeries) {
        tailSma = series.zoneIndependentSma.last().takeIf(Double::isFinite)?.let { (series.base + it).toFloat() }
        tailEma = series.zoneIndependentEma.last().takeIf(Double::isFinite)?.let { (series.base + it).toFloat() }
    }

    private fun range(right: Double, span: Double) {
        api.timeScale.setVisibleLogicalRange(LogicalRange((right - floor - span).toFloat(), (right - floor).toFloat()))
    }

    fun publish(series: ChartSeries, right: Double, span: Double, cross: Int?, move: Boolean, update: Boolean, page: Boolean, submitted: Long) {
        if (page) {
            floor = 0
            whole(series)
        } else if (update) {
            val index = series.bars.lastIndex
            val last = series.bars[index]
            lastBase = last
            setTailAverages(series)
            candles.update(bar(last))
            volume.update(histogram(last))
            sma.update(average(series, index, series.zoneIndependentSma))
            ema.update(average(series, index, series.zoneIndependentEma))
        }
        if (move) range(right, span)
        if (cross != null && cross - floor in series.bars.indices) {
            val entry = series.bars[cross - floor]
            api.setCrosshairPosition(ticks(entry.close), time(entry), candles)
        }
        commands++
        if ((commands % 15 == 1 || page) && !sampling) {
            sampling = true
            val ack = System.nanoTime()
            api.timeScale.getVisibleLogicalRange {
                Log.i(TAG, "ACK,${System.nanoTime() - ack}")
                visual {
                    Log.i(TAG, "VISIBLE,${System.nanoTime() - submitted}")
                    sampling = false
                }
            }
        }
    }

    fun checkTail(at: Long, close: Long, done: (Boolean) -> Unit) {
        val expected = requireNotNull(lastBase)
        val first = bar(requireNotNull(firstBar))
        candles.dataByIndex<CandlestickData>(size - 1) { result ->
            volume.dataByIndex<HistogramData>(size - 1) { qty ->
                val tail = result == bar(expected) && expected.from.epochSecond == at &&
                    result.close.toLong() == close && qty?.value == histogram(expected).value
                candles.dataByIndex<CandlestickData>(0) { actualFirst ->
                    sma.dataByIndex<LineData>(size - 1) { actualSma ->
                        ema.dataByIndex<LineData>(size - 1) { actualEma ->
                            done(tail && actualFirst == first && actualSma?.value == tailSma && actualEma?.value == tailEma)
                        }
                    }
                }
            }
        }
    }

    private fun visual(done: () -> Unit) {
        web.postVisualStateCallback(System.nanoTime(), object : WebView.VisualStateCallback() {
            override fun onComplete(requestId: Long) = done()
        })
    }

    private fun measureBridge(index: Int) {
        if (index >= 12 || !view.isAttachedToWindow) return
        val start = System.nanoTime()
        web.evaluateJavascript("0") {
            Log.i(TAG, "JS_NOOP,${System.nanoTime() - start}")
            measureBridge(index + 1)
        }
    }

    fun destroy() {
        if (started) api.remove()
        view.removeView(web)
        web.destroy()
    }
}
