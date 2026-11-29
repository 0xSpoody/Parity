package dev.parity.mobile

import android.os.SystemClock
import android.util.Log
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.unit.dp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.repeatOnLifecycle
import java.math.BigDecimal
import java.math.BigInteger
import java.math.RoundingMode
import java.time.Instant
import java.util.UUID
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject

internal fun portfolioQuery(kind: String, vararg entries: Pair<String, Any?>) =
    JSONObject().put("kind", kind).apply { entries.forEach { (key, value) -> put(key, value) } }

internal fun JSONObject.portfolioNumber(key: String): BigDecimal? = optJSONObject(key)?.let {
    val scale = it.getInt("scale")
    val coefficient = it.getString("coefficient")
    require(scale in 0..18 && coefficient.length <= 40)
    BigDecimal(BigInteger(coefficient), scale)
}

internal data class PortfolioSnapshot(
    val account: UUID, val epoch: UUID, val book: UUID, val generation: UUID,
    val revision: Long, val market: Long, val coverage: String, val pending: Boolean,
    val positions: Int, val currency: String, val numbers: Map<String, String?>,
    val allocation: List<Pair<String, String>>,
) {
    companion object {
        fun read(o: JSONObject): PortfolioSnapshot {
            require(o.getInt("version") == 1)
            val revision = o.getLong("revision")
            val market = o.getLong("market")
            val coverage = o.getString("coverage")
            require(revision >= 0 && market >= 0 && coverage in setOf("complete", "stale", "missing", "incomplete"))
            val amounts = listOf("economic", "cash", "capital", "income", "realized", "unrealized", "long", "short", "notional", "gross", "net")
            val allocation = o.optJSONArray("allocation")
            require((allocation?.length() ?: 0) <= 16)
            fun uuid(field: String) = UUID.fromString(o.getString(field))
            return PortfolioSnapshot(uuid("account"), uuid("epoch"), uuid("book"), uuid("generation"),
                revision, market, coverage, o.getBoolean("pending"), o.getInt("open_positions"), o.getString("currency_code"),
                amounts.associateWith { o.portfolioNumber(it)?.toPlainString() },
                List(allocation?.length() ?: 0) { index ->
                    val row = requireNotNull(allocation).getJSONObject(index)
                    label(row.getString("asset")) to requireNotNull(row.portfolioNumber("value")).toPlainString()
                })
        }
    }
}

/** Keep durable journal continuity independent of replaceable display images. */
internal class PortfolioContinuity(private val initial: PortfolioSnapshot) {
    var cursor = initial.revision
        private set
    var snapshot = initial
        private set

    fun apply(reply: JSONObject): PortfolioSnapshot? {
        require(reply.getInt("version") == 1 && reply.getString("epoch") == initial.epoch.toString())
        val through = reply.getLong("through")
        val head = reply.getLong("head")
        require(reply.getLong("after") == cursor && through in cursor..head)
        val entries = reply.getJSONArray("entries")
        require(entries.length() <= 32 && through - cursor == entries.length().toLong())
        val identities = HashSet<UUID>()
        for (i in 0 until entries.length()) {
            val entry = entries.getJSONObject(i)
            require(entry.getLong("sequence") == cursor + i + 1)
            require(identities.add(UUID.fromString(entry.getString("id"))))
        }
        val display = reply.optJSONObject("display")?.let(PortfolioSnapshot::read)
        if (display != null) {
            require(display.account == initial.account && display.epoch == initial.epoch &&
                display.book == initial.book && display.generation == initial.generation &&
                display.revision == head && head == through && display.market >= snapshot.market)
        }
        cursor = through
        if (display == null || display == snapshot) return null
        snapshot = display
        return display
    }
}

private enum class PortfolioPage { Overview, Holdings, Performance, Risk, Exposure }

private data class PortfolioRow(val identity: JSONObject, val key: ListingKey, val stable: String, val fields: JSONObject) {
    companion object {
        fun read(row: JSONObject): PortfolioRow {
            val identity = row.getJSONObject("key")
            val key = ListingKey(UUID.fromString(identity.getString("instrument")), identity.text("listing")?.let(UUID::fromString))
            return PortfolioRow(identity, key, key.stable + ":" + identity.getInt("book"), row)
        }
    }
}

private data class AnalyticsDisplay(val metrics: JSONObject?, val coordinates: FloatArray, val revision: Long)

private suspend fun TradingSession.portfolioAnalytics(): AnalyticsDisplay = withContext(Dispatchers.Default) {
    val reply = portfolio(portfolioQuery("analytics"))
    val series = reply.getJSONArray("points")
    require(series.length() <= 256 && reply.getString("series") == "economic_value")
    val points = DoubleArray(series.length()) { requireNotNull(series.getJSONObject(it).portfolioNumber("value")).toDouble() }
    val minimum = points.minOrNull() ?: 0.0
    val range = ((points.maxOrNull() ?: 0.0) - minimum).takeIf { it > 0 } ?: 1.0
    AnalyticsDisplay(reply.optJSONObject("metrics"),
        FloatArray(points.size) { ((points[it] - minimum) / range).toFloat() }, reply.getLong("revision"))
}

@Composable
internal fun PortfolioScreen(model: AppModel, open: (ListingKey) -> Unit, broker: () -> Unit) {
    val trading by model.trading.values.collectAsStateWithLifecycle()
    val owner = LocalLifecycleOwner.current
    var page by rememberSaveable { mutableStateOf(PortfolioPage.Overview) }
    var snapshot by remember(trading.slot) { mutableStateOf<PortfolioSnapshot?>(null) }
    var status by remember(trading.slot) { mutableStateOf<String?>(null) }
    var request by remember { mutableIntStateOf(0) }
    LaunchedEffect(owner, trading.slot, trading.online, request) {
        if (!trading.online) { snapshot = null; return@LaunchedEffect }
        owner.lifecycle.repeatOnLifecycle(Lifecycle.State.STARTED) {
            while (true) {
                try {
                    val start = SystemClock.elapsedRealtimeNanos()
                    val initial = PortfolioSnapshot.read(model.trading.portfolio(portfolioQuery("snapshot")))
                    val stream = PortfolioContinuity(initial)
                    snapshot = initial
                    status = null
                    Log.i("ParityFixturePerf", "portfolio_snapshot_ms=" + (SystemClock.elapsedRealtimeNanos() - start) / 1_000_000.0)
                    while (true) {
                        try {
                            model.trading.portfolioStream(initial.epoch, stream.cursor, stream.snapshot.market) { reply ->
                                val update = withContext(Dispatchers.Default) { stream.apply(reply) } ?: stream.snapshot
                                snapshot = if (update.revision == reply.getLong("head")) update else update.copy(pending = true)
                                status = null
                            }
                            delay(80)
                        } catch (unavailable: java.io.IOException) {
                            snapshot = null
                            status = "Portfolio connection interrupted"
                            delay(600)
                        }
                    }
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failed: Exception) {
                    snapshot = null
                    status = when ((failed as? FixtureError)?.code) {
                        401, 403 -> "Portfolio authorization unavailable"
                        409 -> "Refreshing the portfolio snapshot"
                        else -> "Portfolio connection interrupted"
                    }
                    delay(600)
                }
            }
        }
    }
    val book = snapshot
    Column(Modifier.fillMaxSize().testTag("portfolio-workspace")) {
        Heading("Portfolio")
        TradingAccounts(model.trading, trading)
        listOf(PortfolioPage.entries.take(3), PortfolioPage.entries.drop(3)).forEach { line ->
            Row(Modifier.fillMaxWidth().selectableGroup()) {
                line.forEach { target -> Segment(target.name, page == target, { page = target }, Modifier.weight(1f)) }
            }
        }
        Rule()
        when {
            !trading.available -> Notice("Portfolio unavailable", "Start the synthetic execution fixture to access investment accounts.")
            trading.slot == null -> Notice("Choose an investment account", "Sign in to view its portfolio journal.")
            !trading.online -> Notice("Portfolio disconnected", "Waiting for the authorized session.")
            book == null -> Notice(status ?: "Loading portfolio", "Reading a versioned account snapshot.") { request++ }
            book.pending -> Notice("Portfolio updating", "Waiting for a consistent accounting and market snapshot.")
            else -> when (page) {
                PortfolioPage.Holdings -> key(book.book, book.revision) { PortfolioHoldings(book, model.trading, open) }
                PortfolioPage.Exposure -> LazyColumn { item { PortfolioExposure(book, model.trading) } }
                else -> key(book.book, book.revision) {
                    PortfolioMeasures(book, model.trading, page, broker)
                }
            }
        }
    }
}

@Composable
private fun PortfolioHoldings(book: PortfolioSnapshot, trading: TradingSession, open: (ListingKey) -> Unit) {
    var rows by remember { mutableStateOf<List<PortfolioRow>>(emptyList()) }
    var next by remember { mutableStateOf<JSONObject?>(null) }
    var more by remember { mutableStateOf(false) }
    var failed by remember { mutableStateOf(false) }
    var selected by remember { mutableStateOf<PortfolioRow?>(null) }
    var transactions by remember { mutableStateOf(false) }
    var sortByValue by rememberSaveable { mutableStateOf(false) }
    var onlyPriced by rememberSaveable { mutableStateOf(false) }
    val scope = rememberCoroutineScope()
    suspend fun load(cursor: JSONObject?): Pair<List<PortfolioRow>, JSONObject?> = withContext(Dispatchers.Default) {
        val page = trading.portfolio(portfolioQuery("holdings", "revision" to book.revision, "after" to cursor))
        require(page.getLong("revision") == book.revision)
        val items = page.getJSONArray("rows")
        require(items.length() <= 32)
        List(items.length()) { PortfolioRow.read(items.getJSONObject(it)) } to page.optJSONObject("next")
    }
    LaunchedEffect(Unit) {
        while (true) {
            try {
                val (fresh, cursor) = load(null)
                if (rows.size <= 32) next = cursor
                rows = fresh + rows.drop(32)
                failed = false
            } catch (cancelled: CancellationException) { throw cancelled }
            catch (_: Exception) { failed = true; rows = emptyList(); next = null }
            delay(900)
        }
    }
    val visible = remember(rows, sortByValue, onlyPriced) {
        val filtered = if (onlyPriced) rows.filter { it.fields.portfolioNumber("value") != null } else rows
        if (sortByValue) filtered.sortedWith(compareByDescending<PortfolioRow> { it.fields.portfolioNumber("value") }.thenBy { it.stable })
        else filtered
    }
    val logos = BatchLogos(remember(visible) { visible.map { it.key.instrument } }, trading::logos)
    LazyColumn(contentPadding = PaddingValues(bottom = 24.dp)) {
        item {
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                ActionLabel(if (sortByValue) "Catalog order" else "Sort by value", { sortByValue = !sortByValue })
                ActionLabel(if (onlyPriced) "All holdings" else "Priced holdings", { onlyPriced = !onlyPriced })
            }
            ActionLabel("Transactions", { transactions = true })
            if (book.positions == 0) Notice("No holdings", "This investment account has no open positions.")
            if (failed) Notice("Holdings unavailable", "Waiting for the current accounting revision.")
        }
        items(visible, key = { it.stable }) { row ->
            val fields = row.fields
            val name = fields.text("symbol") ?: row.key.instrument.toString().take(8)
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
                InstrumentLogo(fields.text("symbol").orEmpty(), logos[row.key.instrument])
                Text(name, style = MaterialTheme.typography.titleMedium)
            }
            StateLabel(label(fields.getString("asset")))
            for ((title, key) in listOf("Quantity" to "quantity", "Market price or NAV" to "price", "Acquisition basis" to "basis",
                "Economic value" to "value", "Gross realized P&L" to "realized", "Gross unrealized P&L" to "unrealized")) {
                Readout(title, fields.portfolioNumber(key)?.toPlainString(), true)
            }
            Readout("Price observation", fields.text("observed")?.let { FinancialText.time(Instant.parse(it), "UTC") })
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                ActionLabel("Instrument", { open(row.key) })
                ActionLabel("Acquisition lots", { selected = row })
            }
            Rule()
        }
        if (next != null) item {
            ActionLabel("More holdings", {
                if (!more) scope.launch {
                    more = true
                    try {
                        val (items, cursor) = load(next)
                        rows = (rows + items).distinctBy { it.stable }.take(256)
                        next = cursor.takeIf { rows.size < 256 }
                    } catch (cancelled: CancellationException) { throw cancelled }
                    catch (_: Exception) { failed = true }
                    finally { more = false }
                }
            }, enabled = !more)
        }
    }
    selected?.let { row -> PortfolioRecords(trading, book, row) { selected = null } }
    if (transactions) PortfolioRecords(trading, book, null) { transactions = false }
}

@Composable
private fun PortfolioMeasures(book: PortfolioSnapshot, trading: TradingSession, page: PortfolioPage, broker: () -> Unit) {
    var analytics by remember { mutableStateOf<AnalyticsDisplay?>(null) }
    LaunchedEffect(page) {
        while (true) {
            try { analytics = trading.portfolioAnalytics().takeIf { it.revision == book.revision } }
            catch (cancelled: CancellationException) { throw cancelled }
            catch (_: Exception) { analytics = null }
            delay(2_000)
        }
    }
    LazyColumn(contentPadding = PaddingValues(bottom = 16.dp)) {
        item {
            if (page == PortfolioPage.Overview) {
                val amount = { field: String -> book.numbers[field]?.let { it + " " + book.currency } }
                SectionName("Economic value")
                DataValue(amount("economic") ?: "Unavailable")
                StateLabel("Coverage " + label(book.coverage) + " · Accounting revision " + book.revision)
                for ((title, key) in listOf("Investment-account cash" to "cash", "Net contributions" to "capital",
                    "Gross realized P&L" to "realized", "Gross unrealized P&L" to "unrealized", "Investment income" to "income")) {
                    Readout(title, amount(key), true)
                }
                SectionName("Economic value history")
                PortfolioValueLine(analytics?.coordinates)
                ActionLabel("Broker observations", broker)
            } else {
                SectionName(page.name)
                val metrics = analytics?.metrics
                if (metrics == null) {
                    Notice("Metrics unavailable", "A continuous, fully valued sample with one accounting revision is required.")
                } else {
                    val start = FinancialText.time(Instant.parse(metrics.getString("start")), "UTC")
                    val end = FinancialText.time(Instant.parse(metrics.getString("end")), "UTC")
                    StateLabel("$start to $end · " + metrics.getInt("samples") + " one-second intervals · V1")
                    fun percentage(name: String) = metrics.text(name)?.toBigDecimalOrNull()?.movePointRight(2)
                        ?.setScale(2, RoundingMode.HALF_EVEN)?.toPlainString()?.plus("%")
                    if (page == PortfolioPage.Risk) {
                        Readout("Current drawdown", percentage("current_drawdown"), true)
                        Readout("Maximum drawdown", percentage("maximum_drawdown"), true)
                        Readout("Time under water", metrics.text("underwater_seconds")?.plus(" s"), true)
                        Readout("Historical VaR · 95%", percentage("var"), true)
                        Readout("Expected shortfall · 95%", percentage("expected_shortfall"), true)
                    } else {
                        Readout("Cumulative return", percentage("cumulative"), true)
                        Readout("Absolute gain", metrics.portfolioNumber("absolute")?.toPlainString(), true)
                        PortfolioValueLine(analytics?.coordinates)
                        StateLabel("Net return over a fixed accounting revision")
                    }
                }
            }
        }
    }
}

@Composable
private fun PortfolioValueLine(points: FloatArray?) {
    val color = LocalParityColors.current.ink
    if (points == null || points.size < 2) {
        Text("Waiting for a complete value series", style = MaterialTheme.typography.bodySmall)
        return
    }
    Canvas(Modifier.fillMaxWidth().height(96.dp).testTag("portfolio-value-history")) {
        val dx = size.width / (points.size - 1)
        val top = 4.dp.toPx()
        val height = (size.height - 2 * top).coerceAtLeast(1f)
        for (i in 1 until points.size) {
            drawLine(color, Offset((i - 1) * dx, top + (1f - points[i - 1]) * height),
                Offset(i * dx, top + (1f - points[i]) * height), strokeWidth = 1.dp.toPx())
        }
    }
}

@Composable
private fun PortfolioExposure(book: PortfolioSnapshot, trading: TradingSession) {
    var scenario by remember(book.book, book.revision) { mutableStateOf<JSONObject?>(null) }
    var failed by remember(book.book, book.revision) { mutableStateOf(false) }
    val scope = rememberCoroutineScope()
    SectionName("Exposure " + book.currency)
    Readout("Long exposure", book.numbers["long"], true)
    Readout("Short exposure", book.numbers["short"], true)
    Readout("Gross market exposure", book.numbers["gross"], true)
    Readout("Net market exposure", book.numbers["net"], true)
    Readout("Futures contract notional", book.numbers["notional"], true)
    if (book.allocation.isNotEmpty()) {
        SectionName("Economic value by asset class")
        book.allocation.forEach { (asset, value) -> Readout(asset, value, true) }
    }
    SectionName("Equity scenario")
    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        listOf(-0.10, 0.10).forEach { shock ->
            ActionLabel(if (shock < 0) "Down 10%" else "Up 10%", {
                scope.launch {
                    try {
                        scenario = trading.portfolio(portfolioQuery("scenario", "revision" to book.revision, "shock" to shock))
                        failed = false
                    } catch (cancelled: CancellationException) { throw cancelled }
                    catch (_: Exception) { scenario = null; failed = true }
                }
            }, enabled = book.coverage == "complete", stroke = true)
        }
    }
    if (failed) Notice("Scenario unavailable", "A complete supported valuation is required.")
    scenario?.let {
        fun amount(key: String) = it.text(key)?.toBigDecimalOrNull()?.setScale(2, RoundingMode.HALF_EVEN)?.toPlainString()
        Readout("Original value", amount("before"), true)
        Readout("Scenario value", amount("after"), true)
        Readout("Estimated change", amount("delta"), true)
        StateLabel("V1 · Equity price shock · Cash held constant")
    }
}

@Composable
private fun PortfolioRecords(trading: TradingSession, book: PortfolioSnapshot, row: PortfolioRow?, close: () -> Unit) {
    var records by remember { mutableStateOf<List<JSONObject>>(emptyList()) }
    var next by remember { mutableStateOf<Long?>(0L) }
    var failed by remember { mutableStateOf(false) }
    var busy by remember { mutableStateOf(false) }
    val scope = rememberCoroutineScope()
    suspend fun read() {
        val cursor = next ?: return
        if (busy) return
        busy = true
        try {
            val params = if (row == null) portfolioQuery("transactions", "after" to cursor, "revision" to book.revision)
            else portfolioQuery("lots", "key" to row.identity, "offset" to cursor, "revision" to book.revision)
            val reply = trading.portfolio(params)
            require(reply.getLong("revision") == book.revision)
            val list = reply.getJSONArray("rows")
            require(list.length() <= 32)
            records = (records + List(list.length()) { list.getJSONObject(it) }).take(128)
            next = reply.text("next")?.toLongOrNull()?.takeIf { records.size < 128 }
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (_: Exception) { failed = true }
        finally { busy = false }
    }
    LaunchedEffect(Unit) { read() }
    ParitySheet(if (row == null) "Transactions" else "Acquisition lots", close) {
        if (failed) Notice("Records unavailable", "Open the detail again after the next portfolio snapshot.")
        if (records.isEmpty() && !busy && !failed) Text("No records")
        if (row != null) StateLabel("FIFO v1")
        LazyColumn(Modifier.heightIn(max = 320.dp)) {
            items(records, key = { it.getString("id") }) { record ->
                SectionName(record.text("classification")?.let(::label) ?: "Lot")
                Readout("Quantity", record.portfolioNumber("quantity")?.toPlainString(), true)
                Readout(if (row == null) "Price or amount" else "Gross basis",
                    record.portfolioNumber(if (row == null) "amount" else "gross")?.toPlainString(), true)
                Readout("Charges", record.portfolioNumber("charges")?.toPlainString(), true)
                Rule()
            }
        }
        if (next != null) ActionLabel("More records", { scope.launch { read() } }, enabled = !busy && !failed)
    }
}
