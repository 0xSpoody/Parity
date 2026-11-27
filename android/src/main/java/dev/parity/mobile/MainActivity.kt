package dev.parity.mobile

import android.animation.ValueAnimator
import android.graphics.Color as AndroidColor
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
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.saveable.rememberSaveableStateHolder
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import androidx.lifecycle.lifecycleScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch

class MainActivity : ComponentActivity() {
    private val model by viewModels<AppModel>()

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        if (BuildConfig.IDENTITY_ENDPOINT.isNotEmpty()) {
            startActivity(android.content.Intent(this, IdentityActivity::class.java))
            finish()
            return
        }
        val appearance = AppearanceStore(this)
        setContent {
            var mode by remember { mutableStateOf(appearance.appearance) }
            var reduced by remember { mutableStateOf(appearance.reduceMotion) }
            val dark = when (mode) {
                Appearance.Dark -> true
                Appearance.Light -> false
                Appearance.System -> isSystemInDarkTheme()
            }
            SideEffect {
                val bars = if (dark) SystemBarStyle.dark(AndroidColor.TRANSPARENT)
                    else SystemBarStyle.light(AndroidColor.TRANSPARENT, AndroidColor.TRANSPARENT)
                enableEdgeToEdge(statusBarStyle = bars, navigationBarStyle = bars)
            }
            ParityTheme(dark, reduced || !ValueAnimator.areAnimatorsEnabled()) {
                ParityApp(model, mode, { appearance.appearance = it; mode = it },
                    reduced, { appearance.reduceMotion = it; reduced = it })
            }
        }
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

    override fun onStart() {
        super.onStart()
        if (BuildConfig.IDENTITY_ENDPOINT.isEmpty()) model.foreground(true)
    }

    override fun onStop() {
        if (BuildConfig.IDENTITY_ENDPOINT.isEmpty()) model.foreground(false)
        super.onStop()
    }
}

private enum class Workspace(val title: String, val glyph: Glyph, val page: Destination) {
    Market("Market", Glyph.Market, Destination.Discover),
    Trade("Trade", Glyph.Trade, Destination.Orders),
    Portfolio("Portfolio", Glyph.Portfolio, Destination.Portfolio),
}

@Composable
private fun ParityApp(
    model: AppModel, appearance: Appearance, setAppearance: (Appearance) -> Unit,
    reduced: Boolean, setReduced: (Boolean) -> Unit,
) {
    var workspace by rememberSaveable { mutableStateOf(Workspace.Market) }
    var route by rememberSaveable { mutableStateOf(Destination.Discover) }
    var previous by rememberSaveable { mutableStateOf(Destination.Discover) }
    var settingsReturn by rememberSaveable { mutableStateOf(Destination.Discover) }
    var chartContext by rememberSaveable { mutableStateOf<String?>(null) }
    var fullChart by rememberSaveable { mutableStateOf(false) }
    var palette by rememberSaveable { mutableStateOf(false) }
    var portfolioPicker by rememberSaveable { mutableStateOf(false) }
    var paletteQuery by rememberSaveable { mutableStateOf("") }
    var marketQuery by rememberSaveable { mutableStateOf("") }
    var kind by rememberSaveable { mutableStateOf<String?>(null) }
    var venue by rememberSaveable { mutableStateOf<String?>(null) }
    var segment by rememberSaveable { mutableStateOf<String?>(null) }
    val stateHolder = rememberSaveableStateHolder()
    val p = LocalParityColors.current
    val enabled by model.enabled.collectAsStateWithLifecycle()
    val key = remember(chartContext) { chartContext?.let(ListingKey::parse) }
    fun go(to: Workspace) {
        workspace = to
        fullChart = false
        route = to.page
    }
    fun openKey(key: ListingKey) {
        if (route != Destination.Detail) previous = route
        chartContext = key.stable
        fullChart = false
        route = Destination.Detail
        palette = false
    }
    fun open(asset: Asset) = openKey(asset.key)
    fun watchlists() { workspace = Workspace.Market; route = Destination.Watchlists; fullChart = false }
    fun back() {
        if (fullChart) {
            fullChart = false
            return
        }
        route = previous.takeUnless { it == Destination.Detail } ?: Destination.Discover
        workspace = when (route) {
            Destination.Broker -> Workspace.Trade
            else -> Workspace.entries.firstOrNull { it.page == route } ?: Workspace.Market
        }
    }
    fun settings() {
        if (route != Destination.Settings) {
            settingsReturn = route
            route = Destination.Settings
        }
    }
    fun closeSettings() {
        route = settingsReturn
    }
    LaunchedEffect(route, key, enabled) { if (enabled) model.show(route, key.takeIf { route == Destination.Detail }) }
    LaunchedEffect(palette, paletteQuery, marketQuery, kind, venue, segment) {
        val filter = if (palette) SearchFilter(paletteQuery.takeUnless { it.startsWith(">") }.orEmpty())
            else SearchFilter(marketQuery, kind, venue, segment)
        model.search(filter)
    }
    BackHandler(fullChart || route == Destination.Detail || route == Destination.Settings || route != Destination.Discover) {
        when {
            route == Destination.Settings -> closeSettings()
            fullChart || route == Destination.Detail -> back()
            route == Destination.Broker -> go(Workspace.Trade)
            else -> go(Workspace.Market)
        }
    }
    BoxWithConstraints(Modifier.fillMaxSize().background(p.canvas).windowInsetsPadding(WindowInsets.safeDrawing)) {
        val wide = maxWidth >= 720.dp
        val short = maxHeight < 500.dp
        val chartHeight = if (fullChart) (maxHeight - if (short) 148.dp else 246.dp).coerceAtLeast(160.dp)
            else if (wide) 390.dp else 300.dp
        Column(Modifier.fillMaxSize().imePadding()) {
            if (!fullChart) {
                AppMasthead(model, { paletteQuery = ""; portfolioPicker = false; palette = true }, ::settings,
                    onOrders = { go(Workspace.Trade) }, showOrders = workspace != Workspace.Trade,
                    market = route == Destination.Discover || route == Destination.Watchlists || route == Destination.Detail)
                Rule()
            }
            Row(Modifier.weight(1f).fillMaxWidth()) {
                if (wide && !fullChart) {
                    WorkspaceRail(workspace, ::go)
                    Box(Modifier.width(1.dp).fillMaxHeight().background(p.divider))
                }
                Box(Modifier.weight(1f).fillMaxHeight(), contentAlignment = Alignment.TopCenter) {
                    val screenId = if (route == Destination.Detail) "detail_${key?.stable}" else route.name
                    stateHolder.SaveableStateProvider(screenId) {
                        Column(Modifier.widthIn(max = if (wide) 1220.dp else 620.dp).fillMaxSize()
                            .padding(horizontal = if (fullChart) 8.dp else Edge)) {
                            if (!enabled && route != Destination.Settings) {
                                Notice("Fixture session ended", "Start a new local session from Settings.", ::settings)
                            } else when (route) {
                                Destination.Discover -> {
                                    ActionLabel("Watchlists", ::watchlists)
                                    MarketScreen(model, marketQuery, { marketQuery = it }, kind, { kind = it },
                                        venue, { venue = it }, segment, { segment = it }, ::open)
                                }
                                Destination.Watchlists -> {
                                    ActionLabel("Market", { go(Workspace.Market) })
                                    WatchlistScreen(model, ::open)
                                }
                                Destination.Orders -> {
                                    ActionLabel("Chart workspace", { if (chartContext == null) { paletteQuery = ""; portfolioPicker = false; palette = true }
                                        else { previous = Destination.Orders; route = Destination.Detail } })
                                    OrdersScreen(model.trading)
                                }
                                Destination.Portfolio -> PortfolioScreen(model, ::openKey) {
                                    workspace = Workspace.Trade
                                    route = Destination.Broker
                                }
                                Destination.Broker -> {
                                    ActionLabel("Back to trade", { go(Workspace.Trade) })
                                    BrokerAccountScreen(model, key) { paletteQuery = ""; portfolioPicker = true; palette = true }
                                }
                                Destination.Settings -> SettingsScreen(model, appearance, setAppearance, reduced, setReduced, ::closeSettings)
                                Destination.Detail -> InstrumentScreen(model, chartHeight, fullChart, short,
                                    { fullChart = !fullChart }, ::back, { go(Workspace.Trade) }, { go(Workspace.Portfolio) })
                            }
                        }
                    }
                }
            }
            if (!wide && !fullChart) WorkspaceBar(workspace, ::go)
        }
    }
    if (palette && enabled) {
        CommandPalette(model, paletteQuery, { paletteQuery = it }, { palette = false }, { asset ->
            if (portfolioPicker) { chartContext = asset.key.stable; palette = false } else open(asset)
        }, listingsOnly = portfolioPicker) { target ->
            palette = false
            when (target) {
                PaletteAction.Market -> go(Workspace.Market)
                PaletteAction.Watchlists -> watchlists()
                PaletteAction.Orders -> go(Workspace.Trade)
                PaletteAction.Portfolio -> go(Workspace.Portfolio)
                PaletteAction.Settings -> settings()
                PaletteAction.Reconnect -> model.refresh()
            }
        }
    }
}

@Composable
private fun AppMasthead(
    model: AppModel, search: () -> Unit, settings: () -> Unit, onOrders: () -> Unit, showOrders: Boolean, market: Boolean,
) {
    val p = LocalParityColors.current
    Row(Modifier.fillMaxWidth().padding(start = Edge, end = 8.dp).heightIn(min = 56.dp),
        verticalAlignment = Alignment.CenterVertically) {
        Text("Parity", style = MaterialTheme.typography.headlineLarge, color = p.ink)
        Spacer(Modifier.width(12.dp))
        if (market) ConnectionMark(model, Modifier.weight(1f))
        else ExecutionMark(model.trading, Modifier.weight(1f))
        if (showOrders) Tool(Glyph.Trade, "Active orders", onOrders)
        Tool(Glyph.Search, "Global search", search)
        Tool(Glyph.Settings, "Settings", settings)
    }
}

@Composable
private fun ExecutionMark(trading: TradingSession, modifier: Modifier) {
    val (online, signedIn) = remember(trading) {
        trading.values.map { it.online to (it.slot != null) }.distinctUntilChanged()
    }.collectAsStateWithLifecycle(initialValue = false to false).value
    val p = LocalParityColors.current
    val label = when {
        online -> "Fixture online"
        signedIn -> "Execution reconnecting"
        else -> "Synthetic fixture"
    }
    Column(modifier.padding(vertical = 8.dp)) {
        StateLabel(label, if (online) p.positive else p.quiet)
    }
}

@Composable
private fun ConnectionMark(model: AppModel, modifier: Modifier = Modifier) {
    val state by model.connection.collectAsStateWithLifecycle()
    val p = LocalParityColors.current
    Column(modifier.padding(vertical = 8.dp)) {
        StateLabel(state.status, when (state) {
            ConnectionState.Live -> p.positive
            ConnectionState.Denied, ConnectionState.Unavailable -> p.caution
            else -> p.quiet
        }, Modifier.testTag("connection"))
    }
}

@Composable
private fun WorkspaceBar(selected: Workspace, navigate: (Workspace) -> Unit) {
    val p = LocalParityColors.current
    Column(Modifier.background(p.surface)) {
        Rule()
        Row(Modifier.fillMaxWidth().selectableGroup()) {
            Workspace.entries.forEach { page ->
                val active = page == selected
                Column(Modifier.weight(1f).heightIn(min = 56.dp).selectable(active, role = Role.Tab, onClick = { navigate(page) })
                    .testTag("nav-${page.page.name}").padding(bottom = 8.dp),
                    horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    Box(Modifier.fillMaxWidth().height(2.dp).background(if (active) p.ink else p.surface))
                    Spacer(Modifier.height(2.dp))
                    Mark(page.glyph, if (active) p.ink else p.quiet, Modifier.size(19.dp))
                    Text(page.title, color = if (active) p.ink else p.quiet, style = MaterialTheme.typography.labelMedium, maxLines = 2)
                }
            }
        }
    }
}

@Composable
private fun WorkspaceRail(selected: Workspace, navigate: (Workspace) -> Unit) {
    val p = LocalParityColors.current
    Column(Modifier.width(132.dp).fillMaxHeight().background(p.surface).selectableGroup().padding(top = 20.dp)) {
        Workspace.entries.forEach { page ->
            val active = page == selected
            Row(Modifier.fillMaxWidth().heightIn(min = Target).background(if (active) p.elevated else p.surface)
                .selectable(active, role = Role.Tab, onClick = { navigate(page) }).testTag("nav-${page.page.name}")
                .padding(horizontal = 12.dp), verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                Mark(page.glyph, if (active) p.ink else p.quiet, Modifier.size(18.dp))
                Text(page.title, style = MaterialTheme.typography.labelLarge, color = if (active) p.ink else p.quiet)
            }
        }
    }
}
