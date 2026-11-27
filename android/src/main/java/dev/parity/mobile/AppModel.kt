package dev.parity.mobile

import android.app.Application
import android.content.Context
import android.util.Log
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import java.util.UUID
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject

data class Watchlist(val id: String, val name: String, val keys: List<ListingKey> = emptyList()) {
    fun move(index: Int, direction: Int): Watchlist {
        val target = index + direction
        if (index !in keys.indices || target !in keys.indices) return this
        return copy(keys = keys.toMutableList().apply { add(target, removeAt(index)) })
    }
}

private fun initialLists() = listOf(Watchlist("starter", "Market watch"))

internal class WatchlistStore(context: Context) {
    private val prefs = context.getSharedPreferences("fixture_watchlists", Context.MODE_PRIVATE)

    fun read(): List<Watchlist> = runCatching {
        val top = JSONArray(prefs.getString("lists", "[]"))
        require(top.length() <= 5)
        List(top.length()) { index ->
            val row = top.getJSONObject(index)
            val keys = row.getJSONArray("keys")
            require(keys.length() <= 50)
            Watchlist(row.getString("id"), row.getString("name"), List(keys.length()) { ListingKey.parse(keys.getString(it)) }.distinct())
        }.ifEmpty(::initialLists)
    }.getOrElse { initialLists() }

    fun active(): String? = prefs.getString("active", null)

    fun write(lists: List<Watchlist>, active: String) {
        val doc = JSONArray(lists.map { list -> JSONObject().put("id", list.id).put("name", list.name)
            .put("keys", JSONArray(list.keys.map(ListingKey::stable))) })
        prefs.edit().putString("lists", doc.toString()).putString("active", active).apply()
    }

    fun clear() { prefs.edit().clear().apply() }
}

enum class Destination { Discover, Watchlists, Orders, Portfolio, Broker, Settings, Detail }

data class Browse(
    val assets: List<Asset> = emptyList(),
    val loading: Boolean = true,
    val error: String? = null,
    val cursor: String? = null,
    val partial: Boolean = false,
)

class AppModel(application: Application) : AndroidViewModel(application) {
    private val storage = WatchlistStore(application)
    private val client = runCatching { fixtureClient(application) }.getOrNull()
    private val api = client?.let(::FixtureApi)
    private val market = client?.let(::FixtureMarket)
    internal val chart = ChartSession(api, viewModelScope)
    internal val trading = TradingSession(application, api, viewModelScope)
    private val rowFlows = LinkedHashMap<ListingKey, MutableStateFlow<MarketRow>>()
    private val pendingRows = LinkedHashMap<ListingKey, MarketRow>()
    private var published = 0L
    private val rowDisplay = DisplayPublication {
        pendingRows.forEach { (key, value) ->
            val flow = row(key)
            if (flow.value != value) { flow.value = value; published++ }
        }
        pendingRows.clear()
    }
    private val desired = MutableStateFlow(emptySet<Select>())
    private val scope = MutableStateFlow<MarketScope?>(null)
    private val active = MutableStateFlow(false)
    private val retry = MutableStateFlow(0)
    private val filter = MutableStateFlow(SearchFilter())
    private var destination = Destination.Discover
    private var detailKey: ListingKey? = null
    private var detailJob: Job? = null
    private var pageJob: Job? = null
    private var watchJob: Job? = null
    private var searchGeneration: UUID? = null
    private val _browse = MutableStateFlow(Browse())
    val browse = _browse.asStateFlow()
    private val _detail = MutableStateFlow<Asset?>(null)
    val detail = _detail.asStateFlow()
    private val _detailError = MutableStateFlow<String?>(null)
    val detailError = _detailError.asStateFlow()
    private val _assets = MutableStateFlow<Map<ListingKey, Asset?>>(emptyMap())
    val assets = _assets.asStateFlow()
    private val _connection = MutableStateFlow(ConnectionState.Offline)
    val connection = _connection.asStateFlow()
    private val _lists = MutableStateFlow(storage.read())
    val lists = _lists.asStateFlow()
    private val _selected = MutableStateFlow(storage.active()?.takeIf { id -> _lists.value.any { it.id == id } } ?: _lists.value.first().id)
    val selected = _selected.asStateFlow()
    private val _enabled = MutableStateFlow(true)
    val enabled = _enabled.asStateFlow()

    init {
        viewModelScope.launch {
            chart.values.map { it.identity?.selector }.distinctUntilChanged().collect { updateDesired() }
        }
        viewModelScope.launch {
            combine(filter, active, retry) { f, running, _ -> f to running }.collectLatest { (current, running) ->
                if (running && _enabled.value) {
                    pageJob?.cancel()
                    _browse.value = Browse()
                    if (current.query.isNotBlank()) delay(220)
                    query(current, null)
                }
            }
        }
        viewModelScope.launch {
            combine(desired, active, retry) { wants, running, _ -> wants to running }.collectLatest { (wants, running) ->
                if (!running || !_enabled.value) {
                    stale()
                    _connection.value = if (_enabled.value) ConnectionState.Background else ConnectionState.Offline
                } else if (wants.isEmpty()) {
                    _connection.value = ConnectionState.Offline
                } else {
                    delay(90)
                    connect(wants)
                }
            }
        }
    }

    fun foreground(running: Boolean) {
        active.value = running
        trading.foreground(running && _enabled.value)
        if (running && _enabled.value) {
            refreshSelected()
            chart.refresh()
        } else {
            pageJob?.cancel()
            watchJob?.cancel()
            detailJob?.cancel()
            chart.pause()
            stale()
        }
    }

    fun search(next: SearchFilter) { filter.value = next }

    internal suspend fun portfolioListing(key: ListingKey): Asset? =
        if (_enabled.value) api?.detail(key)?.first else null

    fun loadMore() {
        val after = _browse.value.cursor ?: return
        if (_browse.value.loading || pageJob?.isActive == true) return
        pageJob = viewModelScope.launch { query(filter.value, after) }
    }

    private suspend fun query(request: SearchFilter, after: String?) {
        val client = api
        if (client == null) {
            _browse.value = Browse(loading = false, error = "Install the fixture certificate and start the local server.")
            return
        }
        _browse.update { it.copy(loading = true, error = null) }
        val started = System.nanoTime()
        try {
            val page = client.search(request, after)
            if (!active.value || request != filter.value || !_enabled.value) return
            if (after != null && page.generation != searchGeneration) {
                _browse.value = Browse(loading = false, error = "Catalog changed. Refresh your search.")
                return
            }
            val previous = searchGeneration
            if (previous != null && previous != page.generation) {
                _assets.value = emptyMap()
                stale()
                refreshSelected()
            }
            searchGeneration = page.generation
            val assets = if (after == null) page.assets else (_browse.value.assets + page.assets).distinctBy(Asset::key).take(100)
            _browse.value = Browse(assets, false, cursor = page.cursor.takeIf { assets.size < 100 }, partial = page.partial)
            updateDesired()
            Log.i("ParityFixturePerf", "search_ns=${System.nanoTime() - started} rows=${page.assets.size}")
        } catch (cancelled: CancellationException) {
            Log.i("ParityFixturePerf", "search_cancelled_ns=${System.nanoTime() - started}")
            throw cancelled
        } catch (failure: Exception) {
            _browse.update { it.copy(loading = false, error = message(failure), cursor = null) }
        }
    }

    fun show(screen: Destination, key: ListingKey? = null) {
        destination = screen
        if (detailKey != key) {
            chart.close()
            detailKey = key
            _detail.value = null
            _detailError.value = null
        }
        refreshSelected()
    }

    private fun refreshSelected() {
        val client = api ?: return
        if (!active.value || !_enabled.value) return
        if (destination != Destination.Detail) chart.close()
        detailJob?.cancel()
        watchJob?.cancel()
        if (destination == Destination.Detail) detailKey?.let { requested ->
            _detailError.value = null
            detailJob = viewModelScope.launch {
                try {
                    val (asset, _) = client.detail(requested)
                    if (detailKey == requested) {
                        _detail.value = asset
                        chart.open(asset.key.takeIf { asset.live }, chart.values.value.frame)
                        updateDesired()
                    }
                } catch (cancelled: CancellationException) { throw cancelled }
                catch (failure: Exception) {
                    _detail.value = null
                    _detailError.value = message(failure)
                    updateDesired()
                }
            }
        }
        if (destination == Destination.Watchlists) {
            val list = currentList()
            watchJob = viewModelScope.launch {
                val relevant = _assets.value.filterKeys { it in list.keys }.toMutableMap()
                _assets.value = relevant.toMap()
                for (key in list.keys) {
                    if (relevant[key] == null) {
                        relevant[key] = try { client.detail(key).first }
                        catch (cancelled: CancellationException) { throw cancelled }
                        catch (_: Exception) { null }
                    }
                }
                if (_selected.value == list.id) { _assets.value = relevant.toMap(); updateDesired() }
            }
        }
        updateDesired()
    }

    private fun updateDesired() {
        val keys = when (destination) {
            Destination.Discover -> _browse.value.assets.take(12).filter(Asset::live).map(Asset::key)
            Destination.Watchlists -> currentList().keys.filter { _assets.value[it]?.live == true }
            Destination.Detail -> listOfNotNull(_detail.value?.takeIf(Asset::live)?.key)
            Destination.Settings, Destination.Orders, Destination.Portfolio, Destination.Broker -> emptyList()
        }
        val next = buildSet {
            keys.distinct().forEach { key ->
                add(Select(key, 1)); add(Select(key, 3))
                if (destination == Destination.Detail && key.listing != null) add(Select(key, 2))
                if (destination == Destination.Detail) chart.values.value.identity?.selector?.takeIf { it.key == key }?.let(::add)
            }
        }
        val requestedKeys = next.map(Select::key).toSet()
        desired.value.map(Select::key).filterNot { it in requestedKeys }.forEach {
            pendingRows.remove(it)
            rowFlows[it]?.value = MarketRow()
        }
        desired.value = next
    }

    // Compose observes only its individual row. The fixture catalog limits the number of possible keys.
    fun row(key: ListingKey) = rowFlows.getOrPut(key) { MutableStateFlow(MarketRow()) }

    private suspend fun connect(wants: Set<Select>) {
        val client = api ?: run { _connection.value = ConnectionState.Unavailable; return }
        val stream = market ?: return
        for (attempt in 0..5) {
            stale()
            _connection.value = if (attempt == 0) ConnectionState.Connecting else ConnectionState.Retrying
            if (attempt != 0) delay((350L shl (attempt - 1)).coerceAtMost(5000L))
            try {
                val authority = client.health()
                val changed = scope.value?.generation?.let { it != authority.generation } ?: false
                scope.value = authority
                if (changed) {
                    _detail.value = null
                    _browse.value = Browse()
                    refresh()
                    return
                }
                var frames = 0L
                var decodeNs = 0L
                val socketStart = System.nanoTime()
                withContext(Dispatchers.Default) {
                    stream.stream(authority, wants) { application, nanos ->
                        frames++
                        decodeNs += nanos
                        withContext(Dispatchers.Main.immediate) {
                            pendingRows.putAll(application.rows)
                            if (pendingRows.isNotEmpty()) rowDisplay.request()
                            if (application.snapshot) {
                                chart.snapshot(wants, application.chart)
                                _connection.value = ConnectionState.Live
                                Log.i("ParityFixturePerf", "subscription_snapshot_ns=${System.nanoTime() - socketStart} keys=${wants.size}")
                            } else chart.accept(application.chart)
                            if (frames % 128 == 0L) Log.i("ParityFixturePerf", "frames=$frames decode_avg_ns=${decodeNs / frames} row_publications=$published")
                        }
                    }
                }
            } catch (cancelled: CancellationException) {
                stale()
                throw cancelled
            } catch (failure: Exception) {
                stale()
                if (wants.any { it.field == 4 }) chart.refresh()
                if (failure is FixtureError && failure.code == 401) { _connection.value = ConnectionState.Denied; return }
            }
        }
        _connection.value = ConnectionState.Unavailable
    }

    fun refresh() {
        retry.update { it + 1 }
        _assets.value = emptyMap()
        refreshSelected()
        chart.refresh()
    }

    private fun stale() {
        rowDisplay.cancel()
        pendingRows.clear()
        rowFlows.values.forEach { it.value = it.value.copy(stale = true, hasBook = false) }
        chart.stale()
    }

    private fun currentList() = _lists.value.first { it.id == _selected.value }

    fun selectList(id: String) {
        if (_lists.value.none { it.id == id }) return
        _selected.value = id
        storage.write(_lists.value, id)
        refreshSelected()
    }

    fun createList(name: String) {
        val text = name.trim().take(32)
        if (text.isEmpty() || _lists.value.size >= 5) return
        val list = Watchlist(UUID.randomUUID().toString(), text)
        _lists.update { it + list }
        selectList(list.id)
    }

    fun deleteList() {
        if (_lists.value.size <= 1) return
        _lists.update { all -> all.filterNot { it.id == _selected.value } }
        selectList(_lists.value.first().id)
    }

    fun toggle(asset: Asset) {
        _assets.update { it + (asset.key to asset) }
        editList { list ->
            if (asset.key in list.keys) list.copy(keys = list.keys - asset.key)
            else if (list.keys.size < 50) list.copy(keys = list.keys + asset.key) else list
        }
    }

    fun remove(key: ListingKey) = editList { it.copy(keys = it.keys - key) }
    fun move(index: Int, direction: Int) = editList { it.move(index, direction) }

    private fun editList(change: (Watchlist) -> Watchlist) {
        _lists.update { all -> all.map { if (it.id == _selected.value) change(it) else it } }
        storage.write(_lists.value, _selected.value)
        refreshSelected()
    }

    fun logout() {
        _enabled.value = false
        trading.logout()
        trading.foreground(false)
        storage.clear()
        _lists.value = initialLists()
        _selected.value = _lists.value.first().id
        _assets.value = emptyMap()
        _browse.value = Browse(loading = false)
        _detail.value = null
        scope.value = null
        chart.close()
        rowFlows.values.forEach { it.value = MarketRow() }
        desired.value = emptySet()
        detailJob?.cancel(); watchJob?.cancel(); pageJob?.cancel()
        retry.update { it + 1 }
    }

    fun loginFixture() { _enabled.value = true; trading.foreground(active.value); refresh() }

    override fun onCleared() {
        client?.let { transport ->
            Dispatchers.IO.dispatch(EmptyCoroutineContext) {
                transport.dispatcher.cancelAll()
                transport.connectionPool.evictAll()
            }
        }
    }

    private fun message(failure: Exception) = when ((failure as? FixtureError)?.kind) {
        "unauthorized" -> "The synthetic session was denied."
        "stale_catalog", "invalid_cursor" -> "Catalog changed. Refresh to use the current edition."
        "unknown_instrument_or_listing" -> "This listing is unavailable in the current fixture."
        "invalid_search" -> "Enter a shorter, supported instrument query."
        else -> "The local fixture is unavailable. Try again when it is running."
    }
}
