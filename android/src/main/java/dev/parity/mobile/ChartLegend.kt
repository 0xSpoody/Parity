package dev.parity.mobile

import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.State
import androidx.compose.runtime.derivedStateOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.unit.IntSize
import java.time.ZoneId
import java.time.format.DateTimeFormatter

@Composable
internal fun ChartLegend(plot: Plot, frame: PlotFrame, size: IntSize, selection: State<Double?>, volumeScale: Int) {
    val active by remember(selection) { derivedStateOf { selection.value != null } }
    if (!active) return
    val inspected by remember(plot, frame, size, selection) {
        derivedStateOf { selection.value?.let { plot.inspect(frame, it, size.width, size.height) } }
    }
    val item = inspected
    if (item == null) {
        Text("No candle at selection", style = MaterialTheme.typography.labelSmall)
        return
    }
    val formatter = remember(frame.zone) { DateTimeFormatter.ofPattern("MMM d HH:mm z").withZone(ZoneId.of(frame.zone)) }
    val candle = item.candle
    val time = remember(formatter, candle.from, item.count) {
        val interval = if (item.count == 1) "Exact source candle" else "Display interval \u00B7 ${item.count} candles"
        "${formatter.format(candle.from)} \u00B7 $interval"
    }
    val price = remember(candle, frame.scale) {
        "O ${decimal(candle.open, frame.scale)}  H ${decimal(candle.high, frame.scale)}" +
            "  L ${decimal(candle.low, frame.scale)}  C ${decimal(candle.close, frame.scale)}"
    }
    val volume = remember(candle, volumeScale) {
        val status = when (candle.phase) { 1 -> "Active"; 2 -> "Provisional"; else -> "Final" }
        "Volume ${exactChartValue(candle.volume, volumeScale)} \u00B7 $status" +
            if (candle.quality and 1 != 0) "" else " ? Incomplete"
    }
    Text(time, style = MaterialTheme.typography.labelMedium)
    Text(price, style = MaterialTheme.typography.labelSmall)
    Text(volume, style = MaterialTheme.typography.labelSmall)
}
