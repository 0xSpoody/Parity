package dev.parity.mobile

import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.platform.LocalFocusManager
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import parity.gateway.v1.GatewayWire as Wire

private val MarketTypes = listOf("equity" to "Equity", "fundunit" to "ETF and funds", "benchmark" to "Index", "future" to "Futures", "option" to "Options")

@Composable
internal fun MarketScreen(
    model: AppModel, query: String, setQuery: (String) -> Unit, kind: String?, setKind: (String?) -> Unit,
    venue: String?, setVenue: (String?) -> Unit, segment: String?, setSegment: (String?) -> Unit, open: (Asset) -> Unit,
) {
    val result by model.browse.collectAsStateWithLifecycle()
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val pinned = remember(lists, selected) { lists.firstOrNull { it.id == selected }?.keys.orEmpty().toSet() }
    val focus = LocalFocusManager.current
    var venues by remember { mutableStateOf(emptyMap<String, String>()) }
    var segments by remember { mutableStateOf(emptyMap<String, String>()) }
    LaunchedEffect(result.assets) {
        if (venues.size < 64) venues = venues + result.assets.mapNotNull { a -> a.venueId?.let { it to (a.venue ?: "Venue") } }
        if (segments.size < 64) segments = segments + result.assets.mapNotNull { a ->
            a.segmentId?.let { it to (a.venue.orEmpty() + " / " + a.segment.orEmpty()) }
        }
    }
    val listState = rememberLazyListState()
    PrefetchLogos(result.assets)
    Heading("Market", "Synthetic instruments across venues")
    SearchInput(query, { if (it.length <= 100) setQuery(it) }, Modifier.testTag("search")) { focus.clearFocus() }
    LazyRow(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        item { CatalogFilter("Type", kind, MarketTypes, setKind) }
        item { CatalogFilter("Venue", venue, venues.toList(), setVenue) }
        item { CatalogFilter("Segment", segment, segments.toList(), setSegment) }
    }
    MarketColumns()
    LazyColumn(Modifier.fillMaxWidth().testTag("discovery-results"), state = listState,
        contentPadding = PaddingValues(bottom = 12.dp)) {
        if (result.loading && result.assets.isEmpty()) item { Text("Reading catalog…", Modifier.padding(vertical = 16.dp)) }
        if (result.error != null) item { Notice("Search unavailable", result.error.orEmpty(), model::refresh) }
        if (!result.loading && result.assets.isEmpty() && result.error == null)
            item { Notice("No instruments", "Try a different symbol, name or filter.") }
        items(result.assets, key = { it.key.stable }, contentType = { "instrument" }) { asset ->
            InstrumentRow(asset, model, asset.key in pinned, { focus.clearFocus(); open(asset) }, { model.toggle(asset) })
        }
        if (result.cursor != null) item { ActionLabel("More results", model::loadMore) }
        if (result.partial) item { Text("Results are limited. Refine the search.", color = LocalParityColors.current.quiet) }
    }
}

@Composable
private fun CatalogFilter(label: String, selected: String?, options: List<Pair<String, String>>, select: (String?) -> Unit) {
    var open by remember { mutableStateOf(false) }
    val title = options.firstOrNull { it.first == selected }?.second ?: label
    Box {
        Segment(title, selected != null, { open = true })
        DropdownMenu(open, { open = false }, containerColor = LocalParityColors.current.elevated, shape = Corner) {
            DropdownMenuItem(text = { Text("All $label") }, onClick = { open = false; select(null) })
            options.forEach { (key, title) -> DropdownMenuItem(text = { Text(title) }, onClick = { open = false; select(key) }) }
        }
    }
}

@Composable
private fun MarketColumns() {
    val p = LocalParityColors.current
    Row(Modifier.fillMaxWidth().padding(top = 8.dp, bottom = 8.dp), horizontalArrangement = Arrangement.SpaceBetween) {
        Text("Instrument", color = p.quiet, style = MaterialTheme.typography.labelMedium)
        Text("Last / change", Modifier.padding(end = Target), color = p.quiet, style = MaterialTheme.typography.labelMedium)
    }
    Rule()
}

@Composable
internal fun InstrumentRow(asset: Asset, model: AppModel, pinned: Boolean, open: () -> Unit, toggle: () -> Unit) {
    val p = LocalParityColors.current
    Row(Modifier.fillMaxWidth().drawBehind {
        val stroke = 1.dp.toPx()
        val baseline = size.height - stroke / 2f
        drawLine(p.divider, Offset(0f, baseline), Offset(size.width, baseline), stroke)
    }.padding(bottom = 1.dp).heightIn(min = 64.dp), verticalAlignment = Alignment.CenterVertically) {
        Row(Modifier.weight(1f).heightIn(min = 64.dp).clickable(role = Role.Button, onClick = open)
            .padding(vertical = 8.dp).testTag("row-${asset.symbol}"),
            verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            val subtitle = remember(asset.name, asset.venue) { listOfNotNull(asset.venue, asset.name).joinToString(" · ") }
            InstrumentLogo(asset.name, asset.logos)
            Column(Modifier.weight(3f), verticalArrangement = Arrangement.spacedBy(2.dp)) {
                Text(asset.symbol, style = MaterialTheme.typography.titleMedium, maxLines = 1, overflow = TextOverflow.Ellipsis)
                Text(subtitle, style = MaterialTheme.typography.bodySmall,
                    color = p.quiet, maxLines = 1, overflow = TextOverflow.Ellipsis)
            }
            RowQuote(asset, model, Modifier.weight(2f))
        }
        Tool(if (pinned) Glyph.Check else Glyph.Add,
            if (pinned) "Remove ${asset.symbol} from watchlist" else "Add ${asset.symbol} to watchlist", toggle)
    }
}

@Composable
private fun RowQuote(asset: Asset, model: AppModel, modifier: Modifier) {
    val p = LocalParityColors.current
    val row = remember(asset.key) { model.row(asset.key) }
    val display by remember(row) { row.map(::rowPrice).distinctUntilChanged() }.collectAsStateWithLifecycle(initialValue = EmptyPrice)
    val price = remember(display.last, display.scale) { FinancialText.scaled(display.last, display.scale) }
    val change = remember(display.change) { display.change?.let { FinancialText.wide(it.high, it.low) } }
    val percent = remember(change, display.denominator) { FinancialText.percent(change, display.denominator) }
    val direction = if (percent != null) change?.signum() else null
    val status = remember(asset.live, asset.status, asset.currency, display.stale, display.last == null, direction, percent) {
        when {
            !asset.live -> asset.status.replaceFirstChar(Char::uppercase)
            display.stale -> if (display.last == null) "Awaiting quote" else "Stale"
            display.last == null -> "No last price"
            direction == 1 -> "Up $percent"
            direction == -1 -> "Down ${percent.orEmpty().removePrefix("-")}"
            direction == 0 -> "Flat $percent"
            else -> asset.currency ?: "Current"
        }
    }
    val ink = when {
        !asset.live -> p.quiet
        display.stale -> p.caution
        display.last == null -> p.quiet
        direction == 1 -> p.positive
        direction == -1 -> p.negative
        else -> p.quiet
    }
    Column(modifier, horizontalAlignment = Alignment.End) {
        DataValue(price)
        Text(status, style = MaterialTheme.typography.labelMedium, color = ink, textAlign = TextAlign.End)
    }
}

private data class RowPrice(val last: Long?, val scale: Int, val stale: Boolean, val change: Wire.Wide?, val denominator: Long?)
private val EmptyPrice = RowPrice(null, 0, true, null, null)

private fun rowPrice(row: MarketRow): RowPrice {
    val quote = row.quote
    val statistics = row.stat
    return RowPrice(quote?.takeIf { it.hasLast() }?.last, row.priceScale, row.stale || quote?.lastFresh == false,
        statistics?.takeIf { it.hasChange() && it.fresh }?.change,
        statistics?.takeIf { it.hasRatioDenominator() }?.ratioDenominator)
}

@Composable
internal fun WatchlistScreen(model: AppModel, open: (Asset) -> Unit) {
    val p = LocalParityColors.current
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val metadata by model.assets.collectAsStateWithLifecycle()
    val active = lists.firstOrNull { it.id == selected } ?: lists.first()
    var create by rememberSaveable { mutableStateOf(false) }
    var deleting by rememberSaveable { mutableStateOf(false) }
    var edit by rememberSaveable { mutableStateOf(false) }
    var name by rememberSaveable { mutableStateOf("") }
    val listState = rememberLazyListState()
    Heading("Watchlists", "${active.keys.size} listings in ${active.name}")
    LazyRow(Modifier.fillMaxWidth().selectableGroup(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
        items(lists, key = Watchlist::id) { row -> Segment(row.name, row.id == active.id, { model.selectList(row.id) }) }
    }
    Rule()
    LazyRow(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
        item { ActionLabel("New watchlist", { create = true }, enabled = lists.size < 5) }
        item { ActionLabel(if (edit) "Done" else "Reorder", { edit = !edit }, enabled = active.keys.size > 1) }
        if (lists.size > 1) item { ActionLabel("Delete list", { deleting = true }, tint = p.negative) }
    }
    MarketColumns()
    LazyColumn(Modifier.fillMaxWidth().testTag("watchlist-results"), state = listState, contentPadding = PaddingValues(bottom = 12.dp)) {
        if (active.keys.isEmpty()) item { Notice("No saved listings", "Add listings from Market or an instrument workspace.") }
        itemsIndexed(active.keys, key = { _, key -> key.stable }, contentType = { _, _ -> "instrument" }) { index, key ->
            val asset = metadata[key]
            if (asset == null) {
                Row(Modifier.fillMaxWidth().heightIn(min = 64.dp), verticalAlignment = Alignment.CenterVertically) {
                    Text("Listing unavailable", Modifier.weight(1f), color = p.quiet)
                    ActionLabel("Remove", { model.remove(key) })
                }
                Rule()
            } else InstrumentRow(asset, model, pinned = true, { open(asset) }, { model.remove(key) })
            if (edit) {
                Row {
                    ActionLabel("Move up", { model.move(index, -1) }, enabled = index > 0)
                    ActionLabel("Move down", { model.move(index, 1) }, enabled = index < active.keys.lastIndex)
                }
                Rule()
            }
        }
    }
    if (create) ParitySheet("New watchlist", { create = false }) {
        OutlinedTextField(name, { name = it.take(32) }, Modifier.fillMaxWidth().padding(vertical = 12.dp),
            label = { Text("Watchlist name") }, singleLine = true, shape = Corner)
        ActionLabel("Create", { model.createList(name); create = false; name = "" }, Modifier.fillMaxWidth(),
            enabled = name.isNotBlank(), solid = true)
    }
    if (deleting) ParitySheet("Delete watchlist", { deleting = false }) {
        Text("Remove ${active.name} and its saved listings?", Modifier.padding(vertical = 16.dp))
        ActionLabel("Delete list", { model.deleteList(); deleting = false }, Modifier.fillMaxWidth(), solid = true)
    }
}

internal enum class PaletteAction(val title: String) {
    Market("Open Market"), Watchlists("Open Watchlists"), Orders("Open Orders"), Portfolio("Open Portfolio"),
    Settings("Open Settings"), Reconnect("Reconnect fixture"),
}

@Composable
internal fun CommandPalette(
    model: AppModel, query: String, change: (String) -> Unit, close: () -> Unit, open: (Asset) -> Unit,
    listingsOnly: Boolean = false, action: (PaletteAction) -> Unit,
) {
    val matches by model.browse.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    val command = query.removePrefix(">").trim()
    val visibleActions = remember(command, listingsOnly) {
        if (listingsOnly) emptyList() else PaletteAction.entries.filter { it.title.contains(command, ignoreCase = true) }
    }
    val focus = LocalFocusManager.current
    ParitySheet(if (listingsOnly) "Choose listing" else "Search and commands", close) {
        SearchInput(query, { if (it.length <= 100) change(it) }, Modifier.padding(vertical = 12.dp)) { focus.clearFocus() }
        LazyColumn(Modifier.fillMaxWidth().heightIn(max = 432.dp), contentPadding = PaddingValues(bottom = 12.dp)) {
            if (visibleActions.isNotEmpty()) item { SectionName("Commands") }
            items(visibleActions, key = { it.name }) { item ->
                Row(Modifier.fillMaxWidth().heightIn(min = Target).clickable(role = Role.Button, onClick = { action(item) }),
                    verticalAlignment = Alignment.CenterVertically) { Text(item.title, style = MaterialTheme.typography.titleMedium) }
                Rule()
            }
            if (!query.startsWith(">")) {
                item { SectionName("Instruments") }
                if (matches.loading) item { Text("Reading catalog…", color = p.quiet) }
                if (!matches.loading && matches.assets.isEmpty()) item { Text("No matching instruments", color = p.quiet) }
                val rows = if (listingsOnly) matches.assets.filter { it.key.listing != null } else matches.assets
                items(rows, key = { it.key.stable }) { asset ->
                    Column(Modifier.fillMaxWidth().heightIn(min = Target).clickable(role = Role.Button, onClick = { open(asset) })
                        .padding(vertical = 8.dp)) {
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
                            InstrumentLogo(asset.name, asset.logos)
                            Text(asset.symbol, style = MaterialTheme.typography.titleMedium)
                        }
                        Text(listOfNotNull(asset.name, asset.venue).joinToString(" · "), color = p.quiet)
                    }
                    Rule()
                }
                if (matches.cursor != null) item { ActionLabel("More results", model::loadMore) }
            } else if (visibleActions.isEmpty()) item { Text("No matching commands", color = p.quiet) }
        }
    }
}
