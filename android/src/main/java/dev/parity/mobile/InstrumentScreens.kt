package dev.parity.mobile

import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.foundation.selection.toggleable
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import java.math.BigDecimal
import kotlinx.coroutines.CancellationException

@Composable
internal fun InstrumentScreen(
    model: AppModel, chartHeight: Dp, fullscreen: Boolean, short: Boolean,
    expand: () -> Unit, back: () -> Unit, orders: () -> Unit, portfolio: () -> Unit,
) {
    val asset by model.detail.collectAsStateWithLifecycle()
    val error by model.detailError.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    val item = asset
    if (item == null) {
        Row(Modifier.heightIn(min = Target), verticalAlignment = Alignment.CenterVertically) {
            Tool(Glyph.Back, "Back to listings", back)
            Text("Instrument", style = MaterialTheme.typography.titleLarge)
        }
        if (error != null) Notice("Instrument unavailable", error.orEmpty(), model::refresh)
        else Text("Reading listing…", Modifier.padding(vertical = 16.dp))
        return
    }
    val flow = remember(item.key) { model.row(item.key) }
    val lists by model.lists.collectAsStateWithLifecycle()
    val selected by model.selected.collectAsStateWithLifecycle()
    val pinned = lists.firstOrNull { it.id == selected }?.keys?.contains(item.key) == true
    val scroll = rememberLazyListState()
    val fullScroll = rememberLazyListState()
    Row(Modifier.fillMaxWidth().heightIn(min = Target), verticalAlignment = Alignment.CenterVertically) {
        Tool(Glyph.Back, if (fullscreen) "Exit fullscreen" else "Back to listings", if (fullscreen) expand else back)
        InstrumentLogo(item.name, item.logos)
        Text(if (fullscreen) item.symbol else "Instrument", Modifier.weight(1f), style = MaterialTheme.typography.titleMedium,
            maxLines = 1, overflow = TextOverflow.Ellipsis)
        if (!fullscreen) {
            Tool(Glyph.Watch, if (pinned) "Remove from watchlist" else "Add to watchlist", { model.toggle(item) })
            Tool(Glyph.Trade, "Orders", orders)
        }
    }
    Rule()
    BoxWithConstraints(Modifier.fillMaxSize()) {
        val split = maxWidth >= 760.dp && !fullscreen
        Row(Modifier.fillMaxSize(), horizontalArrangement = Arrangement.spacedBy(if (split) 24.dp else 0.dp)) {
            LazyColumn(Modifier.weight(1f), state = if (fullscreen) fullScroll else scroll,
                contentPadding = PaddingValues(bottom = 12.dp)) {
                if (!fullscreen) item("instrument-title") {
                    Heading(item.symbol, listOfNotNull(item.name, item.venue).joinToString(" · "),
                        style = if (item.symbol.length > 18) MaterialTheme.typography.headlineMedium else MaterialTheme.typography.displaySmall)
                    InstrumentQuote(item, flow)
                }
                item("chart") {
                    TradeControls(item, model.trading, compact = fullscreen, onPortfolio = portfolio) { markers ->
                        ChartPanel(model.chart, markers, chartHeight, fullscreen, short, expand)
                    }
                }
                if (!fullscreen && !split) {
                    item("depth") { MarketDepth(flow) }
                    item("specification") { InstrumentTerms(item, model.trading, flow) }
                }
            }
            if (split) {
                LazyColumn(Modifier.widthIn(min = 248.dp, max = 300.dp).width(272.dp),
                    contentPadding = PaddingValues(bottom = 12.dp)) {
                    item { MarketDepth(flow) }
                    item { InstrumentTerms(item, model.trading, flow) }
                }
            }
        }
    }
}

@Composable
private fun InstrumentQuote(asset: Asset, flow: kotlinx.coroutines.flow.StateFlow<MarketRow>) {
    val record by flow.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    val quote = record.quote
    val last = quote?.takeIf { it.hasLast() }?.last
    val statistics = record.stat
    val price = remember(last, record.priceScale) { FinancialText.scaled(last, record.priceScale) }
    val denominator = statistics?.takeIf { it.hasRatioDenominator() }?.ratioDenominator
    val percentage = remember(record.change, denominator) { FinancialText.percent(record.change, denominator) }
    val change = remember(record.change, record.priceScale) { record.change?.let { BigDecimal(it, record.priceScale).toPlainString() } }
    Column(Modifier.fillMaxWidth().padding(bottom = 12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
        Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            DataValue(price, style = PriceHeadline, alignment = androidx.compose.ui.text.style.TextAlign.Start)
            if (asset.currency != null) Text(asset.currency, color = p.quiet, style = MaterialTheme.typography.titleSmall)
        }
        if (record.stale || quote?.lastFresh != true) StateLabel("Price unavailable or stale", p.caution)
        else StateLabel(when (record.change?.signum()) {
            1 -> "Up $change ${percentage.orEmpty()}".trim()
            -1 -> "Down ${change?.removePrefix("-").orEmpty()} ${percentage.orEmpty().removePrefix("-")}".trim()
            0 -> "Flat"
            else -> "Change unavailable"
        }, when (record.change?.signum()) { 1 -> p.positive; -1 -> p.negative; else -> p.quiet })
        val updated = remember(record.updatedAt, asset.timezone) { FinancialText.time(record.updatedAt, asset.timezone) }
        Text("Updated $updated", color = p.quiet, style = MaterialTheme.typography.bodySmall)
    }
    Rule()
}

@Composable
private fun MarketDepth(flow: kotlinx.coroutines.flow.StateFlow<MarketRow>) {
    val row by flow.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    SectionName("Market depth")
    val best = row.quote?.takeUnless { row.stale || !it.bestFresh }
    Readout("Bid", best?.takeIf { it.hasBid() }?.bid?.price?.let { FinancialText.scaled(it, row.priceScale) }, numeric = true)
    Readout("Offer", best?.takeIf { it.hasAsk() }?.ask?.price?.let { FinancialText.scaled(it, row.priceScale) }, numeric = true)
    if (row.stale || !row.hasBook) {
        StateLabel(if (row.stale) "Depth is stale" else "Depth image unavailable", p.caution, Modifier.padding(vertical = 12.dp))
        return
    }
    Row(Modifier.fillMaxWidth().padding(vertical = 10.dp)) {
        Text("Side", Modifier.weight(1f), color = p.quiet, style = MaterialTheme.typography.labelMedium)
        Text("Price", Modifier.weight(1f), color = p.quiet, textAlign = androidx.compose.ui.text.style.TextAlign.End)
        Text("Quantity", Modifier.weight(1f), color = p.quiet, textAlign = androidx.compose.ui.text.style.TextAlign.End)
    }
    val bids = row.bids.take(5)
    val asks = row.asks.take(5)
    for (level in bids) DepthRow("Bid", FinancialText.scaled(level.price, row.priceScale),
        FinancialText.scaled(level.quantity, row.sizeScale), p.positive)
    for (level in asks) DepthRow("Offer", FinancialText.scaled(level.price, row.priceScale),
        FinancialText.scaled(level.quantity, row.sizeScale), p.negative)
}

@Composable
private fun DepthRow(side: String, price: String, quantity: String, tint: androidx.compose.ui.graphics.Color) {
    Row(Modifier.fillMaxWidth().padding(vertical = 6.dp), verticalAlignment = Alignment.CenterVertically) {
        Text(side, Modifier.weight(1f), color = tint, style = MaterialTheme.typography.bodySmall)
        DataValue(price, Modifier.weight(1f))
        DataValue(quantity, Modifier.weight(1f))
    }
    Rule()
}

@Composable
private fun InstrumentTerms(asset: Asset, trading: TradingSession, flow: kotlinx.coroutines.flow.StateFlow<MarketRow>) {
    val state by trading.values.collectAsStateWithLifecycle()
    val row by flow.collectAsStateWithLifecycle()
    SectionName("Specifications")
    Readout("Catalog status", label(asset.status))
    Readout("Session", row.quote?.takeIf { !row.stale && it.hasSession() }?.session?.toString())
    Readout("Venue / segment", listOfNotNull(asset.venue, asset.segment).joinToString(" / ").ifEmpty { null })
    Readout("Trading timezone", asset.timezone)
    Readout("Tick / quantity increment", listOfNotNull(asset.tick, asset.step).joinToString(" / ").ifEmpty { null }, numeric = true)
    if (asset.expiry != null) Readout("Expiry", asset.expiry)
    if (asset.strike != null) Readout("${asset.right.orEmpty().replaceFirstChar(Char::uppercase)} strike", asset.strike, numeric = true)
    if (asset.multiplier != null) Readout("Lot / multiplier", "${asset.lot} / ${asset.multiplier}", numeric = true)
    Readout("Execution", when {
        asset.referenceOnly -> "Reference only"
        state.available -> "Synthetic fixture"
        else -> "Disabled"
    })
}

@Composable
internal fun BrokerAccountScreen(model: AppModel, key: ListingKey?, select: () -> Unit) {
    val state by model.trading.values.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    var listing by remember(key, state.slot) { mutableStateOf<Asset?>(null) }
    var report by remember(key, state.slot) { mutableStateOf<AccountView?>(null) }
    var failed by remember(key, state.slot) { mutableStateOf(false) }
    var exit by remember(key, state.slot) { mutableStateOf<AccountView.Position?>(null) }
    var quoteCurrency by remember(key, state.slot) { mutableStateOf<Pair<java.util.UUID, String>?>(null) }
    val positionEvidence = remember(state.orders, key) {
        state.orders.filter { it.key == key && it.filled.signum() != 0 }.map { it.id to it.filled }
    }
    LaunchedEffect(key, state.online, state.slot, positionEvidence) {
        failed = false
        if (!state.online) {
            report = null
            exit = null
        }
        if (key?.listing != null && state.online) {
            try {
                if (listing == null) listing = model.portfolioListing(key)
                report = model.trading.account(key)
                if (quoteCurrency == null) listing?.currency?.let { code ->
                    quoteCurrency = model.trading.ticket(key).currency to code
                }
            } catch (cancelled: CancellationException) { throw cancelled }
            catch (_: Exception) { failed = report == null }
        }
    }
    fun currency(id: java.util.UUID) = quoteCurrency?.takeIf { it.first == id }?.second ?: id.toString()
    LazyColumn(contentPadding = PaddingValues(bottom = 16.dp)) {
        item {
            Heading("Portfolio", "Broker observations by account and listing")
            TradingAccounts(model.trading, state)
            Rule()
        }
        item {
            Row(Modifier.fillMaxWidth().padding(vertical = 6.dp), horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalAlignment = Alignment.CenterVertically) {
                Text(listing?.symbol ?: "Listing", Modifier.weight(1f), style = MaterialTheme.typography.titleMedium)
                if (listing == null) ActionLabel("Choose listing", select, stroke = true)
                else Tool(Glyph.Search, "Change listing", select)
            }
        }
        when {
            !state.available -> item { Notice("Portfolio unavailable", "This fixture has execution disabled.") }
            state.slot == null -> item { Notice("Choose an account", "Sign in to read its broker observations.") }
            !state.online -> item { Notice("Broker observations unavailable", "Waiting for the authorized execution connection.") }
            key?.listing == null -> item { Notice("Choose a tradable listing", "Positions and holdings are scoped to a listing.") }
            failed -> item { Notice("Broker observations unavailable", "Check that this account is authorized for the listing.") }
            report == null -> item { Text("Reading broker observations…", color = p.quiet) }
        }
        report?.takeIf { state.online }?.let { view ->
            item {
                StateLabel("Synthetic broker · ${FinancialText.time(view.observed, listing?.timezone)}", p.quiet)
                SectionName("Funds and margin")
                view.balances.forEach { balance ->
                    Text(currency(balance.currency), Modifier.padding(top = 12.dp), style = MaterialTheme.typography.titleMedium)
                    Readout("Available funds", balance.funds, numeric = true)
                    Readout("Available margin", balance.margin, numeric = true)
                    Readout("Utilized margin", balance.used, numeric = true)
                    Readout("Margin requirement", balance.requirement, numeric = true)
                }
            }
            item {
                SectionName("Positions")
                if (view.positions.isEmpty()) Text("No reported positions in this listing", color = p.quiet)
                for (position in view.positions) {
                    Readout(label(position.product), "${position.quantity.toPlainString()} ${currency(position.currency)}", numeric = true)
                    ActionLabel("Review exit", { exit = position }, enabled = position.quantity.signum() != 0 && !state.pending, stroke = true)
                }
            }
            item {
                SectionName("Holdings")
                if (view.holdings.isEmpty()) Text("No reported holdings in this listing", color = p.quiet)
                for (holding in view.holdings) Readout(currency(holding.currency), holding.quantity, numeric = true)
            }
        }
    }
    val activeListing = listing
    val position = exit
    if (activeListing != null && position != null && state.online) {
        OrderTicket(model.trading, activeListing, if (position.quantity.signum() > 0) "sell" else "buy", position) { exit = null }
    }
}

@Composable
internal fun SettingsScreen(
    model: AppModel, appearance: Appearance, setAppearance: (Appearance) -> Unit,
    reduced: Boolean, setReduced: (Boolean) -> Unit, back: () -> Unit,
) {
    val enabled by model.enabled.collectAsStateWithLifecycle()
    val trading by model.trading.values.collectAsStateWithLifecycle()
    val link by model.connection.collectAsStateWithLifecycle()
    var confirmLogout by rememberSaveable { mutableStateOf(false) }
    LazyColumn(contentPadding = PaddingValues(bottom = 16.dp)) {
        item {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Tool(Glyph.Back, "Back to workspace", back)
                Text("Workspace", style = MaterialTheme.typography.titleMedium)
            }
            Heading("Settings")
            SectionName("Appearance")
            Row(Modifier.fillMaxWidth().selectableGroup()) {
                Appearance.entries.forEach { mode ->
                    Segment(mode.title, appearance == mode, { setAppearance(mode) }, Modifier.weight(1f))
                }
            }
            Rule()
            Row(Modifier.fillMaxWidth().heightIn(min = Target)
                .toggleable(reduced, role = Role.Switch, onValueChange = setReduced),
                verticalAlignment = Alignment.CenterVertically) {
                Text("Reduce motion", Modifier.weight(1f))
                Switch(reduced, onCheckedChange = null)
            }
            Rule()
            SectionName("Fixture connection")
            Readout("Market feed", link.status)
            Readout("History", "Local synthetic candle fixture")
            Readout("Execution", if (trading.available) "Isolated synthetic fixture" else "Disabled")
            if (enabled) {
                ActionLabel("Reconnect and refresh", model::refresh, stroke = true)
                ActionLabel("End session and clear watchlists", { confirmLogout = true }, tint = LocalParityColors.current.negative)
            } else ActionLabel("Start fixture session", model::loginFixture, solid = true)
        }
    }
    if (confirmLogout) ParitySheet("End fixture session", { confirmLogout = false }) {
        Text("Sign out of execution and clear saved watchlists on this device.", Modifier.padding(vertical = 16.dp))
        ActionLabel("End session and clear watchlists", {
            confirmLogout = false
            model.logout()
        }, Modifier.fillMaxWidth(), solid = true)
    }
}
