package dev.parity.mobile

import android.app.KeyguardManager
import android.os.SystemClock
import android.view.accessibility.AccessibilityNodeInfo
import androidx.test.core.app.ActivityScenario
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.runBlocking
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class IdentityIntegrationTest {
    @Test fun nativeColdLaunchNeedsDeviceCredential() {
        assumeTrue(BuildConfig.IDENTITY_ENDPOINT.isNotEmpty())
        val host = InstrumentationRegistry.getInstrumentation()
        val secure = host.targetContext.getSystemService(KeyguardManager::class.java).isDeviceSecure
        assumeTrue(!secure)
        ActivityScenario.launch(IdentityActivity::class.java).use {
            fun hasText(node: AccessibilityNodeInfo, text: String): Boolean {
                if (node.isVisibleToUser && node.text?.toString() == text) return true
                return (0 until node.childCount).any { index ->
                    node.getChild(index)?.let { child -> hasText(child, text) } == true
                }
            }
            val deadline = SystemClock.uptimeMillis() + 8000
            do {
                val root = host.uiAutomation.rootInActiveWindow
                if (root != null && hasText(root, "Set a screen lock in Android Settings, then return to Parity.")) {
                    assertTrue(!hasText(root, "Welcome to Parity"))
                    return
                }
                SystemClock.sleep(100)
            } while (SystemClock.uptimeMillis() < deadline)
            error("Expected the device-credential screen on cold launch")
        }
    }

    @Test fun systemTlsReachesIdentityAndRequiresBearer() = runBlocking {
        assumeTrue(BuildConfig.IDENTITY_ENDPOINT.isNotEmpty())
        val host = InstrumentationRegistry.getInstrumentation()
        val api = IdentityApi(identityClient(host.targetContext), BuildConfig.IDENTITY_ENDPOINT)
        val result = runCatching { api.post("status") }
        val denied = result.exceptionOrNull() ?: error("The request without a bearer was accepted")
        if (denied !is IdentityFailure) throw denied
        assertEquals(401, denied.code)
        val request = JSONObject().put("email", "android-network-probe@example.test")
        assertTrue(api.post("register", request).getBoolean("accepted"))
    }
}
