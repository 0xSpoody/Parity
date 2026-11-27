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
import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class MobileIntegrationTest {
    private val instrumentation = InstrumentationRegistry.getInstrumentation()
    private val automation get() = instrumentation.uiAutomation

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
            click("SYN-CURRENCY-OPTION")
            waitFor("Chart")
            scenario.moveToState(Lifecycle.State.CREATED)
            scenario.moveToState(Lifecycle.State.RESUMED)
            waitFor("Live fixture")
            scenario.recreate()
            waitFor("Chart")
            click("‹ Back to listings")
            click("Watchlists")
            click("New watchlist")
            setText("Exercise")
            click("Create")
            waitFor("Exercise")
            click("Discover")
            click("Add SYN-CURRENCY-OPTION to watchlist")
            click("Watchlists")
            waitFor("SYN-CURRENCY-OPTION")
            click("Settings")
            waitFor("Unavailable in Assignment 1")
            click("End session and clear watchlists")
            waitFor("Start fixture session")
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

    private fun waitFor(text: String): AccessibilityNodeInfo = find("text $text") { node ->
        node.text?.toString() == text || node.contentDescription?.toString() == text
    }

    private fun setText(text: String) {
        val field = find("editable field", AccessibilityNodeInfo::isEditable)
        val value = Bundle().apply { putCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE, text) }
        assertTrue(field.performAction(AccessibilityNodeInfo.ACTION_SET_TEXT, value))
    }

    private fun click(text: String) {
        val bounds = Rect().also { waitFor(text).getBoundsInScreen(it) }
        val now = SystemClock.uptimeMillis()
        for (action in listOf(MotionEvent.ACTION_DOWN, MotionEvent.ACTION_UP)) {
            val input = MotionEvent.obtain(now, SystemClock.uptimeMillis(), action, bounds.exactCenterX(), bounds.exactCenterY(), 0)
            input.source = InputDevice.SOURCE_TOUCHSCREEN
            try { assertTrue("Tap $text", automation.injectInputEvent(input, true)) }
            finally { input.recycle() }
        }
    }

    private fun find(label: String, predicate: (AccessibilityNodeInfo) -> Boolean): AccessibilityNodeInfo {
        fun visit(node: AccessibilityNodeInfo): AccessibilityNodeInfo? {
            if (predicate(node) && node.isVisibleToUser) return node
            for (n in 0 until node.childCount) node.getChild(n)?.let { child -> visit(child)?.let { return it } }
            return null
        }
        val end = SystemClock.elapsedRealtime() + 18_000
        while (SystemClock.elapsedRealtime() < end) {
            automation.rootInActiveWindow?.let { root -> visit(root)?.let { return it } }
            SystemClock.sleep(100)
        }
        error("Missing $label")
    }
}
