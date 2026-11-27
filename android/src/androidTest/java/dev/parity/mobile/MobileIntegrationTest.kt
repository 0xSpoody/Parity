package dev.parity.mobile

import android.os.Bundle
import android.os.SystemClock
import android.graphics.Rect
import android.view.InputDevice
import android.view.MotionEvent
import android.view.accessibility.AccessibilityNodeInfo
import androidx.lifecycle.Lifecycle
import androidx.test.core.app.ActivityScenario
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import java.math.BigDecimal
import java.util.UUID
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assume.assumeTrue
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class MobileIntegrationTest {
    private val instrumentation = InstrumentationRegistry.getInstrumentation()
    private val automation get() = instrumentation.uiAutomation

    @Test fun authoritativeChartHistoryAndLiveCandleInteroperate() {
        assumeTrue(InstrumentationRegistry.getArguments().getString("charts") == "true")
        val client = fixtureClient(instrumentation.targetContext)
        val api = FixtureApi(client)
        runBlocking {
            val authority = api.health()
            val option = api.search(SearchFilter("currency-option"), null).assets.single { it.symbol == "SYN-CURRENCY-OPTION" }
            val frame = ChartTimeframe.initial
            val first = api.chart(option.key, frame, null)
            assertEquals(authority.generation, first.identity.generation)
            assertTrue(first.gaps.any { it.reason == "InputLoss" })
            assertTrue(first.rows.any { it.bar == null })
            assertTrue(first.rows.any { it.bar?.quality?.and(2) == 2 })
            val cursor = requireNotNull(first.next)
            assertEquals(api.chart(option.key, frame, cursor), api.chart(option.key, frame, cursor))

            val active = kotlinx.coroutines.CompletableDeferred<ChartChange>()
            val connection = launch {
                FixtureMarket(client).stream(authority, setOf(first.identity.selector)) { applied, _ ->
                    applied.chart.firstOrNull { it.edition?.bar?.phase == 1 }?.let { active.complete(it) }
                }
            }
            try {
                val chart = withTimeout(12_000) { active.await() }
                assertEquals(first.identity, chart.identity)
                assertTrue(requireNotNull(chart.edition?.bar).high >= chart.edition.bar.close)
            } finally {
                connection.cancel()
            }
        }
        ActivityScenario.launch(MainActivity::class.java).use {
            waitFor("Live fixture")
            setText("currency-option")
            navigate("SYN-CURRENCY-OPTION", "Chart")
            click("5m")
            waitFor("Financial chart")
            navigate("Full chart", "Exit fullscreen")
            waitFor("Financial chart")
            click("Exit fullscreen")
            waitFor("Back to listings")
        }
    }

    @Test fun localHttpsCatalogAndActualGatewayConnect() {
        val api = FixtureApi(fixtureClient(instrumentation.targetContext))
        runBlocking {
            val scope = api.health()
            val result = api.search(SearchFilter(query = "SYN-EQ"), null)
            val cash = result.assets.filter { it.venue == "FIXTURE-XA" || it.venue == "FIXTURE-XB" }
            assertEquals(2, cash.size)
            assertEquals(1, cash.map { it.key.instrument }.distinct().size)
            assertEquals(2, cash.map { it.key.listing }.distinct().size)
            assertEquals(scope.generation, result.generation)
            val filtered = api.search(SearchFilter("SYN-EQ", venue = cash.first().venueId), null)
            assertEquals(cash.first().key, filtered.assets.single().key)
            val option = api.search(SearchFilter("currency-option"), null).assets.single { it.symbol == "SYN-CURRENCY-OPTION" }
            assertEquals("XYQ", option.currency)
            assertEquals(0, BigDecimal(option.tick!!).compareTo(BigDecimal("0.005")))
            assertEquals("call", option.right)
            assertEquals(0, BigDecimal(option.strike!!).compareTo(BigDecimal("100.25")))
        }

        WatchlistStore(instrumentation.targetContext).clear()
        ActivityScenario.launch(MainActivity::class.java).use { scenario ->
            waitFor("Live fixture")
            setText("currency-option")
            navigate("SYN-CURRENCY-OPTION", "Chart")
            scenario.moveToState(Lifecycle.State.CREATED)
            scenario.moveToState(Lifecycle.State.RESUMED)
            waitFor("Live fixture")
            scenario.recreate()
            waitFor("Chart")
            click("Back to listings")
            click("Watchlists")
            click("New watchlist")
            setText("Exercise")
            click("Create")
            waitFor("Exercise")
            click("Market")
            click("Add SYN-CURRENCY-OPTION to watchlist")
            click("Watchlists")
            waitFor("SYN-CURRENCY-OPTION")
            click("Settings")
            waitFor("Local synthetic candle fixture")
            click("End session and clear watchlists")
            waitFor("End fixture session")
            click("End session and clear watchlists")
            waitFor("Start fixture session")
        }
    }

    @Test fun globalCommandsAndThemeStayNativeAndRestoreWorkspace() {
        ActivityScenario.launch(MainActivity::class.java).use { scenario ->
            click("Global search")
            waitFor("Search and commands")
            click("Open Orders")
            waitFor("Orders")
            click("Settings")
            waitFor("Appearance")
            click("Light")
            waitSelected("Light")
            scenario.recreate()
            waitSelected("Light")
            click("Dark")
            waitSelected("Dark")
            click("Back to workspace")
            waitFor("Orders")
        }
    }

    @Test fun preferenceRoundTripPinsOnlyIdsAndOrder() {
        val storage = WatchlistStore(instrumentation.targetContext)
        val a = ListingKey(UUID.randomUUID(), UUID.randomUUID())
        val b = ListingKey(a.instrument, UUID.randomUUID())
        val list = Watchlist("test", "Fixture order", listOf(a, b)).move(1, -1)
        storage.write(listOf(list), list.id)
        assertEquals(list, WatchlistStore(instrumentation.targetContext).read().single())
        assertEquals("test", storage.active())
        storage.clear()
    }

    @Test fun portfolioUsesAuthorizedBackendAndThreePrimaryDestinations() {
        assumeTrue(InstrumentationRegistry.getArguments().getString("portfolio") == "true")
        val api = FixtureApi(fixtureClient(instrumentation.targetContext))
        runBlocking {
            val session = (api.execution(operation("login", "slot" to 0), null) as org.json.JSONObject).getString("session")
            suspend fun read(query: org.json.JSONObject) = api.execution(operation("portfolio", "query" to query), session) as org.json.JSONObject
            val first = PortfolioSnapshot.read(read(portfolioQuery("snapshot")))
            assertEquals("1500.00", first.numbers["capital"])
            val rows = read(portfolioQuery("holdings", "revision" to first.revision)).getJSONArray("rows")
            assertEquals(1, rows.length())
            val row = rows.getJSONObject(0)
            val quantity = requireNotNull(row.portfolioNumber("quantity"))
            assertTrue(quantity >= BigDecimal("25"))
            row.portfolioNumber("value")?.let { value ->
                assertEquals(0, quantity.multiply(requireNotNull(row.portfolioNumber("price"))).compareTo(value))
            }
            val live = PortfolioContinuity(first)
            live.apply(read(portfolioQuery("delta", "epoch" to first.epoch, "after" to first.revision, "market" to first.market)))
            assertEquals(first.revision, live.cursor)
            api.execution(operation("logout"), session)
            val denied = runCatching { read(portfolioQuery("snapshot")) }.exceptionOrNull() as FixtureError
            assertEquals(401, denied.code)
        }
        instrumentation.targetContext.getSharedPreferences("synthetic_execution_v1", 0).edit().clear().commit()
        ActivityScenario.launch(MainActivity::class.java).use { scenario ->
            waitFor("Live fixture")
            waitFor("Trade")
            navigate("Portfolio", "Overview")
            click("Account A")
            waitFor("Economic value")
            waitFor("1500.00 XTS")
            navigate("Holdings", "Transactions")
            scenario.recreate()
            waitFor("Transactions")
            click("Account B")
            waitFor("No holdings")
            click("Market")
            navigate("Watchlists", "New watchlist")
        }
    }

    private fun waitFor(text: String): AccessibilityNodeInfo = find("text $text") { node ->
        node.text?.toString() == text || node.contentDescription?.toString() == text
    }

    private fun navigate(control: String, destination: String) {
        repeat(3) {
            val target = waitFor(control)
            val button = generateSequence(target) { it.parent }.firstOrNull { it.isClickable } ?: target
            tap(control, button)
            if (findVisible(3_500) { it.text?.toString() == destination || it.contentDescription?.toString() == destination } != null) return
        }
        waitFor(destination)
    }

    private fun waitSelected(text: String): AccessibilityNodeInfo = find("selected $text") { node ->
        node.text?.toString() == text && generateSequence(node) { it.parent }.take(4).any { it.isSelected }
    }

    private fun setText(text: String) {
        val field = find("editable field", AccessibilityNodeInfo::isEditable)
        val value = Bundle().apply { putCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE, text) }
        assertTrue(field.performAction(AccessibilityNodeInfo.ACTION_SET_TEXT, value))
    }

    private fun click(text: String) {
        val action = AccessibilityNodeInfo.AccessibilityAction.ACTION_CLICK.id
        repeat(3) {
            val node = waitFor(text)
            val control = generateSequence(node) { it.parent }.firstOrNull { it.isClickable }
            if (control?.performAction(action) == true) return
            if (control == null) {
                tap(text, node)
                return
            }
            SystemClock.sleep(100)
        }
        val node = waitFor(text)
        tap(text, generateSequence(node) { it.parent }.firstOrNull { it.isClickable } ?: node)
    }

    private fun tap(text: String, node: AccessibilityNodeInfo) {
        val bounds = Rect().also(node::getBoundsInScreen)
        val now = SystemClock.uptimeMillis()
        for (action in listOf(MotionEvent.ACTION_DOWN, MotionEvent.ACTION_UP)) {
            val input = MotionEvent.obtain(now, SystemClock.uptimeMillis(), action, bounds.exactCenterX(), bounds.exactCenterY(), 0)
            input.source = InputDevice.SOURCE_TOUCHSCREEN
            try { assertTrue("Tap $text", automation.injectInputEvent(input, true)) }
            finally { input.recycle() }
        }
    }

    private fun find(label: String, predicate: (AccessibilityNodeInfo) -> Boolean): AccessibilityNodeInfo =
        findVisible(18_000, predicate) ?: error("Missing $label")

    private fun findVisible(timeoutMs: Long, predicate: (AccessibilityNodeInfo) -> Boolean): AccessibilityNodeInfo? {
        fun visit(node: AccessibilityNodeInfo): AccessibilityNodeInfo? {
            if (predicate(node) && node.isVisibleToUser) return node
            for (n in 0 until node.childCount) node.getChild(n)?.let { child -> visit(child)?.let { return it } }
            return null
        }
        val end = SystemClock.elapsedRealtime() + timeoutMs
        while (SystemClock.elapsedRealtime() < end) {
            automation.rootInActiveWindow?.let { root -> visit(root)?.let { return it } }
            SystemClock.sleep(100)
        }
        return null
    }
}
