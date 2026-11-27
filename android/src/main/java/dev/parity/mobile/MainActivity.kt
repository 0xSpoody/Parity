package dev.parity.mobile

import android.os.Bundle
import android.os.Debug
import android.util.Log
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.BackHandler
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.viewModels
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.lifecycleScope
import java.math.BigDecimal
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import parity.gateway.v1.GatewayWire as Wire

class MainActivity : ComponentActivity() {
    private val model by viewModels<AppModel>()

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge(statusBarStyle = SystemBarStyle.dark(android.graphics.Color.TRANSPARENT))
        setContent { ParityTheme { ParityApp(model) } }
        if (intent.getBooleanExtra("fixtureProfile", false)) lifecycleScope.launch {
            var then = System.nanoTime()
            var prior = Debug.getRuntimeStats()
            while (true) {
                delay(5000)
                val now = System.nanoTime()
                val current = Debug.getRuntimeStats()
                fun delta(key: String) = (current[key]?.toLongOrNull() ?: 0) - (prior[key]?.toLongOrNull() ?: 0)
                Log.i("ParityFixturePerf", "sample_ns=${now - then} art_bytes=${delta("art.gc.bytes-allocated")} " +
                    "gc_count=${delta("art.gc.gc-count")} gc_ms=${delta("art.gc.gc-time")} display_hz=${window.decorView.display?.mode?.refreshRate}")
                then = now
                prior = current
            }
        }
    }

    override fun onStart() { super.onStart(); model.foreground(true) }
    override fun onStop() { model.foreground(false); super.onStop() }
}

private val Shell = Color(0xff0a131e)
private val Panel = Color(0xff142333)
private val SurfaceLine = Color(0xff2c4053)
private val Mint = Color(0xff9debc5)
private val Quiet = Color(0xffa9bdd0)
private val Down = Color(0xffffa9af)
private val Inset = 18.dp

@Composable
private fun ParityTheme(content: @Composable () -> Unit) {
    MaterialTheme(colorScheme = darkColorScheme(
        primary = Mint, onPrimary = Color(0xff102820), background = Shell,
        onBackground = Color(0xffecf3fa), surface = Panel, onSurface = Color(0xffecf3fa),
        onSurfaceVariant = Quiet, outline = SurfaceLine, error = Down,
    ), content = content)
}

@Composable
private fun ParityApp(model: AppModel) {
    var selected by rememberSaveable { mutableStateOf(Destination.Discover) }
    var detail by rememberSaveable { mutableStateOf<String?>(null) }
    var query by rememberSaveable { mutableStateOf("") }
    var kind by rememberSaveable { mutableStateOf<String?>(null) }
    var venue by rememberSaveable { mutableStateOf<String?>(null) }
    var segment by rememberSaveable { mutableStateOf<String?>(null) }
    val link by model.connection.collectAsStateWithLifecycle()
    val enabled by model.enabled.collectAsStateWithLifecycle()
    val screen = if (detail == null) selected else Destination.Detail
    LaunchedEffect(screen, detail) { model.show(screen, detail?.let(ListingKey::parse)) }
    LaunchedEffect(query, kind, venue, segment) { model.search(SearchFilter(query, kind, venue, segment)) }
    BackHandler(detail != null) { detail = null }
    fun open(asset: Asset) { detail = asset.key.stable }

    Scaffold(
        containerColor = Shell,
        topBar = {
            Column(Modifier.fillMaxWidth().statusBarsPadding().padding(horizontal = Inset).padding(top = 12.dp, bottom = 12.dp)) {
                Row(Modifier.fillMaxWidth(), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.SpaceBetween) {
                    Text("Parity", style = MaterialTheme.typography.headlineMedium, fontWeight = FontWeight.SemiBold)
                    Surface(color = Panel, shape = RoundedCornerShape(20.dp)) {
                        Text(link.status, Modifier.padding(horizontal = 12.dp, vertical = 7.dp).testTag("connection"),
                            color = if (link == ConnectionState.Live) Mint else Quiet, style = MaterialTheme.typography.labelMedium)
                    }
                }
            }
        },
        bottomBar = {
            NavigationBar(containerColor = Panel) {
                listOf(Destination.Discover, Destination.Watchlists, Destination.Orders, Destination.Settings).forEach { tab ->
                    NavigationBarItem(selected = selected == tab, onClick = { selected = tab; detail = null },
                        icon = { Text(when (tab) { Destination.Discover -> "⌕"; Destination.Watchlists -> "≡"; else -> "⚙" }) },
                        label = { Text(tab.name) }, modifier = Modifier.testTag("nav-${tab.name}"))
                }
            }
        },
    ) { padding ->
        Column(Modifier.fillMaxSize().padding(padding).padding(horizontal = Inset)) {
            if (!enabled && screen != Destination.Settings) {
                Message("Fixture session ended", "Start a new local session from Settings.")
            } else when (screen) {
                Destination.Discover -> Discover(model, query, { query = it }, kind, { kind = it }, venue, { venue = it },
                    segment, { segment = it }, ::open)
                Destination.Watchlists -> Watchlists(model, ::open)
                Destination.Orders -> OrdersScreen(model.trading)
                Destination.Settings -> Settings(model, link, enabled)
                Destination.Detail -> InstrumentDetail(model, { detail = null })
            }
        }
    }
}

@Composable
private fun Discover(
    model: AppModel, query: String, setQuery: (String) -> Unit, kind: String?, setKind: (String?) -> Unit,
    venue: String?, setVenue: (String?) -> Unit, segment: String?, setSegment: (String?) -> Unit, open: (Asset) -> Unit,
) {
    val result by model.browse.collectAsStateWithLifecycle()
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val pinned = lists.firstOrNull { it.id == selected }?.keys.orEmpty().toSet()
    var venues by remember { mutableStateOf(emptyMap<String, String>()) }
    var segments by remember { mutableStateOf(emptyMap<String, String>()) }
    LaunchedEffect(result.assets) {
        venues = venues + result.assets.mapNotNull { a -> a.venueId?.let { it to (a.venue ?: "Venue") } }.toMap()
        segments = segments + result.assets.mapNotNull { a -> a.segmentId?.let { it to (a.venue.orEmpty() + " / " + a.segment.orEmpty()) } }.toMap()
    }
    Section("Discover", "Synthetic instruments across venues")
    OutlinedTextField(query, { if (it.length <= 100) setQuery(it) }, Modifier.fillMaxWidth().testTag("search"),
        label = { Text("Search by symbol or name") }, singleLine = true)
    Row(Modifier.padding(vertical = 4.dp), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
        Choice("Type", kind, listOf("equity" to "Equity", "fundunit" to "ETF and funds", "benchmark" to "Index", "future" to "Futures", "option" to "Options"), setKind)
        Choice("Venue", venue, venues.toList(), setVenue)
        Choice("Segment", segment, segments.toList(), setSegment)
    }
    if (result.loading) LinearProgressIndicator(Modifier.fillMaxWidth())
    if (result.error != null) Message("Search unavailable", result.error.orEmpty(), model::refresh)
    if (!result.loading && result.assets.isEmpty() && result.error == null) Message("No instruments", "Try a different symbol, name or filter.")
    LazyColumn(Modifier.testTag("discovery-results"), verticalArrangement = Arrangement.spacedBy(6.dp), contentPadding = PaddingValues(bottom = 16.dp)) {
        items(result.assets, key = { it.key.stable }) { asset ->
            InstrumentRow(asset, model, asset.key in pinned, { open(asset) }, { model.toggle(asset) })
        }
        if (result.cursor != null) item { TextButton(onClick = model::loadMore) { Text("More results") } }
        if (result.partial) item { Text("Results are limited. Refine the search.", color = Quiet) }
    }
}

@Composable
private fun Choice(label: String, selected: String?, options: List<Pair<String, String>>, select: (String?) -> Unit) {
    var open by remember { mutableStateOf(false) }
    Box {
        FilterChip(selected != null, { open = true }, label = {
            Text(options.firstOrNull { it.first == selected }?.second ?: label, maxLines = 1, overflow = TextOverflow.Ellipsis)
        }, modifier = Modifier.widthIn(max = 126.dp))
        DropdownMenu(open, { open = false }) {
            DropdownMenuItem(text = { Text("All $label") }, onClick = { open = false; select(null) })
            options.forEach { (key, title) -> DropdownMenuItem(text = { Text(title) }, onClick = { open = false; select(key) }) }
        }
    }
}

@Composable
private fun InstrumentRow(asset: Asset, model: AppModel, pinned: Boolean, open: () -> Unit, toggle: () -> Unit) {
    Surface(shape = RoundedCornerShape(12.dp), color = Panel) {
        Row(Modifier.fillMaxWidth().heightIn(min = 72.dp).padding(start = 12.dp), verticalAlignment = Alignment.CenterVertically) {
            Column(Modifier.weight(1f).clickable(onClick = open).padding(vertical = 11.dp).testTag("row-${asset.symbol}")) {
                Text(asset.symbol, fontWeight = FontWeight.SemiBold, maxLines = 1, overflow = TextOverflow.Ellipsis)
                Text(listOfNotNull(asset.name, asset.venue).joinToString(" · "), style = MaterialTheme.typography.bodySmall,
                    color = Quiet, maxLines = 2, overflow = TextOverflow.Ellipsis)
            }
            RowQuote(asset, model)
            IconButton(onClick = toggle, modifier = Modifier.semantics {
                contentDescription = if (pinned) "Remove ${asset.symbol} from watchlist" else "Add ${asset.symbol} to watchlist"
            }) { Text(if (pinned) "✓" else "+", color = Mint, style = MaterialTheme.typography.titleLarge) }
        }
    }
}

@Composable
private fun RowQuote(asset: Asset, model: AppModel) {
    val row = remember(asset.key) { model.row(asset.key) }
    val display by remember(row) { row.map(::rowPrice).distinctUntilChanged() }
        .collectAsStateWithLifecycle(initialValue = emptyRowPrice)
    val last = display.last
    val price = remember(last, display.scale) { FinancialText.scaled(last, display.scale) }
    val change = remember(display.change) { display.change?.let { FinancialText.wide(it.high, it.low) } }
    val percent = remember(change, display.denominator) { FinancialText.percent(change, display.denominator) }
    val status = when {
        !asset.live -> asset.status.replaceFirstChar(Char::uppercase)
        display.stale -> if (last == null) "Awaiting quote" else "Stale"
        last == null -> "No last price"
        percent != null && change?.signum() == 1 -> "Up $percent"
        percent != null && change?.signum() == -1 -> "Down ${percent.removePrefix("-")}"
        percent != null -> "Flat $percent"
        else -> asset.currency ?: "Current"
    }
    Column(Modifier.widthIn(min = 80.dp).padding(start = 8.dp), horizontalAlignment = Alignment.End) {
        Text(price, fontWeight = FontWeight.Medium)
        Text(status, style = MaterialTheme.typography.labelSmall,
            color = if (status.startsWith("Up")) Mint else if (status.startsWith("Down")) Down else Quiet)
    }
}

private data class RowPrice(val last: Long?, val scale: Int, val stale: Boolean, val change: Wire.Wide?, val denominator: Long?)

private val emptyRowPrice = RowPrice(null, 0, true, null, null)

private fun rowPrice(row: MarketRow): RowPrice {
    val quote = row.quote
    val statistics = row.stat
    return RowPrice(quote?.takeIf { it.hasLast() }?.last, row.priceScale, row.stale || quote?.lastFresh == false,
        statistics?.takeIf { it.hasChange() && it.fresh }?.change,
        statistics?.takeIf { it.hasRatioDenominator() }?.ratioDenominator)
}

@Composable
private fun Watchlists(model: AppModel, open: (Asset) -> Unit) {
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val metadata by model.assets.collectAsStateWithLifecycle()
    val active = lists.firstOrNull { it.id == selected } ?: lists.first()
    var create by rememberSaveable { mutableStateOf(false) }
    var name by rememberSaveable { mutableStateOf("") }
    Section("Watchlists", "${active.keys.size} listings in ${active.name}")
    LazyRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        items(lists, key = Watchlist::id) { row -> FilterChip(row.id == active.id, { model.selectList(row.id) }, { Text(row.name) }) }
    }
    Row {
        TextButton({ create = true }, enabled = lists.size < 5) { Text("New watchlist") }
        if (lists.size > 1) TextButton(model::deleteList) { Text("Delete current list") }
    }
    if (active.keys.isEmpty()) Message("Your list is empty", "Add listings from Discover or instrument details.")
    LazyColumn(Modifier.testTag("watchlist-results"), verticalArrangement = Arrangement.spacedBy(8.dp), contentPadding = PaddingValues(bottom = 16.dp)) {
        itemsIndexed(active.keys, key = { _, key -> key.stable }) { index, key ->
            val asset = metadata[key]
            Column {
                if (asset == null) Message("Listing unavailable", "This saved listing is waiting for the current catalog.")
                else InstrumentRow(asset, model, pinned = true, { open(asset) }, { model.remove(key) })
                Row(horizontalArrangement = Arrangement.spacedBy(4.dp)) {
                    TextButton({ model.move(index, -1) }, enabled = index > 0) { Text("Move up") }
                    TextButton({ model.move(index, 1) }, enabled = index < active.keys.lastIndex) { Text("Move down") }
                    if (asset == null) TextButton({ model.remove(key) }) { Text("Remove") }
                }
            }
        }
    }
    if (create) AlertDialog(onDismissRequest = { create = false }, title = { Text("New watchlist") },
        text = { OutlinedTextField(name, { name = it.take(32) }, label = { Text("Watchlist name") }, singleLine = true) },
        confirmButton = { TextButton({ model.createList(name); create = false; name = "" }, enabled = name.isNotBlank()) { Text("Create") } },
        dismissButton = { TextButton({ create = false }) { Text("Cancel") } })
}

@Composable
private fun InstrumentDetail(model: AppModel, back: () -> Unit) {
    val asset by model.detail.collectAsStateWithLifecycle()
    val error by model.detailError.collectAsStateWithLifecycle()
    TextButton(back) { Text("‹ Back to listings") }
    val item = asset
    if (item == null) {
        if (error == null) LinearProgressIndicator(Modifier.fillMaxWidth())
        else Message("Instrument unavailable", error.orEmpty(), model::refresh)
        return
    }
    val quote by remember(item.key) { model.row(item.key) }.collectAsStateWithLifecycle()
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val pinned = lists.firstOrNull { it.id == selected }?.keys?.contains(item.key) == true
    LazyColumn(verticalArrangement = Arrangement.spacedBy(14.dp), contentPadding = PaddingValues(bottom = 18.dp)) {
        item {
            Section(item.symbol, item.name)
            Text(listOfNotNull(item.venue, item.segment, item.kind.replaceFirstChar(Char::uppercase)).joinToString(" · "), color = Quiet)
            Spacer(Modifier.height(8.dp))
            Text("${FinancialText.scaled(quote.quote?.takeIf { it.hasLast() }?.last, quote.priceScale)} ${item.currency.orEmpty()}",
                style = MaterialTheme.typography.displaySmall)
            val statistics = quote.stat
            val percentage = FinancialText.percent(quote.change, statistics?.takeIf { it.hasRatioDenominator() }?.ratioDenominator)
            val change = quote.change?.let { BigDecimal(it, quote.priceScale).toPlainString() }
            Text(if (quote.stale || quote.quote?.lastFresh != true) "Price unavailable or stale" else if (change != null) "Change $change ${percentage.orEmpty()}" else "Change unavailable", color = Quiet)
            Text("Updated ${FinancialText.time(quote.updatedAt, item.timezone)} · Synthetic source", color = Quiet,
                style = MaterialTheme.typography.bodySmall)
            TextButton({ model.toggle(item) }) { Text(if (pinned) "Remove from watchlist" else "Add to watchlist") }
        }
        item { TradeControls(item, model.trading) { ChartPanel(model.chart, it) } }
        item {
            Text("Market depth", style = MaterialTheme.typography.titleMedium)
            val current = quote.quote?.takeUnless { quote.stale || !it.bestFresh }
            Field("Bid", current?.takeIf { it.hasBid() }?.bid?.price?.let { FinancialText.scaled(it, quote.priceScale) })
            Field("Offer", current?.takeIf { it.hasAsk() }?.ask?.price?.let { FinancialText.scaled(it, quote.priceScale) })
            if (quote.hasBook) {
                val levels = (quote.bids.map { "Bid" to it } + quote.asks.map { "Offer" to it }).take(10)
                levels.forEach { (name, level) -> Field(name, "${FinancialText.scaled(level.price, quote.priceScale)} × ${FinancialText.scaled(level.quantity, quote.sizeScale)}") }
            } else Text("Depth image unavailable", color = Quiet, style = MaterialTheme.typography.bodySmall)
        }
        item {
            Text("Specifications", style = MaterialTheme.typography.titleMedium)
            Field("Catalog status", item.status)
            Field("Session", quote.quote?.takeIf { !quote.stale && it.hasSession() }?.session?.toString())
            Field("Trading timezone", item.timezone)
            Field("Tick / quantity increment", listOfNotNull(item.tick, item.step).joinToString(" / ").ifEmpty { null })
            if (item.expiry != null) Field("Expiry", item.expiry)
            if (item.strike != null) Field("${item.right.orEmpty().replaceFirstChar(Char::uppercase)} strike", item.strike)
            if (item.multiplier != null) Field("Lot / multiplier", "${item.lot} / ${item.multiplier}")
            val trading by model.trading.values.collectAsStateWithLifecycle()
            Field("Execution", when {
                item.referenceOnly -> "Reference only"
                trading.available -> "Synthetic only / subject to listing eligibility"
                else -> "Disabled in this fixture"
            })
        }
    }
}

@Composable
private fun Settings(model: AppModel, link: ConnectionState, enabled: Boolean) {
    val trading by model.trading.values.collectAsStateWithLifecycle()
    Section("Settings", "Local synthetic session")
    Field("Market feed", link.status)
    Field("Historical service", "Local synthetic candle fixture")
    Field("Execution", if (trading.available) "Isolated synthetic fixture" else "Disabled")
    if (enabled) {
        TextButton(model::refresh) { Text("Reconnect and refresh") }
        TextButton(model::logout) { Text("End session and clear watchlists") }
    } else TextButton(model::loginFixture) { Text("Start fixture session") }
}

@Composable
private fun Section(heading: String, body: String) {
    Column(Modifier.padding(top = 6.dp, bottom = 12.dp)) {
        Text(heading, style = MaterialTheme.typography.headlineMedium, fontWeight = FontWeight.SemiBold)
        Text(body, style = MaterialTheme.typography.bodyMedium, color = Quiet)
    }
}

@Composable
private fun Field(label: String, value: String?) {
    Row(Modifier.fillMaxWidth().padding(vertical = 8.dp), horizontalArrangement = Arrangement.SpaceBetween) {
        Text(label, color = Quiet, modifier = Modifier.weight(0.5f))
        Text(value ?: "—", modifier = Modifier.weight(0.5f))
    }
    HorizontalDivider(color = SurfaceLine)
}

@Composable
private fun Message(title: String, body: String, retry: (() -> Unit)? = null) {
    Column(Modifier.fillMaxWidth().padding(vertical = 12.dp)) {
        Text(title, style = MaterialTheme.typography.titleMedium)
        Text(body, color = Quiet)
        if (retry != null) TextButton(retry) { Text("Try again") }
    }
}
