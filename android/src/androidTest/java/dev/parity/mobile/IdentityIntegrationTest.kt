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

    @Test fun encryptedSessionRequiresNativeCredentialAndClearsAcrossAccounts() = runBlocking {
        val arguments = InstrumentationRegistry.getArguments()
        val pin = arguments.getString("nativePin")
        assumeTrue(BuildConfig.IDENTITY_ENDPOINT.isNotEmpty() && pin != null)
        val host = InstrumentationRegistry.getInstrumentation()
        check(requireNotNull(pin).matches(Regex("[0-9]{6,12}")))
        val context = host.targetContext
        val automation = host.uiAutomation
        val keyguard = context.getSystemService(KeyguardManager::class.java)
        assertTrue(keyguard.isDeviceSecure)
        fun shell(command: String) {
            android.os.ParcelFileDescriptor.AutoCloseInputStream(automation.executeShellCommand(command)).use { it.readBytes() }
        }
        fun visible(text: String): AccessibilityNodeInfo? {
            fun visit(node: AccessibilityNodeInfo): AccessibilityNodeInfo? {
                if (node.isVisibleToUser && node.text?.toString() == text) return node
                for (index in 0 until node.childCount)
                    node.getChild(index)?.let { visit(it)?.let { match -> return match } }
                return null
            }
            return automation.rootInActiveWindow?.let(::visit)
        }
        val vault = IdentityVault(context)
        vault.clear()
        try {
            ActivityScenario.launch(IdentityActivity::class.java).use {
                val deadline = SystemClock.uptimeMillis() + 18000
                var entered = false
                while (SystemClock.uptimeMillis() < deadline && visible("Welcome to Parity") == null) {
                    if (!entered && (visible("Enter your PIN") != null || visible("Confirm your PIN") != null ||
                                visible("Use PIN") != null || visible("Unlock Parity") != null
                                && automation.rootInActiveWindow?.packageName?.toString() == "com.android.systemui")) {
                        visible("Use PIN")?.performAction(AccessibilityNodeInfo.ACTION_CLICK)
                        SystemClock.sleep(350)
                        shell("input text $pin")
                        shell("input keyevent 66")
                        entered = true
                    }
                    SystemClock.sleep(200)
                }
                assertTrue("Native credential confirmation must unlock the app", visible("Welcome to Parity") != null)
                val first = "12".repeat(32)
                val second = "34".repeat(32)
                vault.write(first)
                val disk = context.getSharedPreferences("identity_vault_v1", 0).getString("encrypted", "").orEmpty()
                assertTrue(disk.isNotEmpty() && first !in disk)
                assertEquals(first, IdentityVault(context).read())
                vault.clear()
                assertTrue(!IdentityVault(context).hasSession)
                vault.write(second)
                assertEquals(second, IdentityVault(context).read())
                val fixtureFile = context.filesDir.resolve("identity-instrumentation-private.json")
                if (arguments.getString("serverRestore") == "true") {
                    val fixture = try { JSONObject(fixtureFile.readText()) } finally { fixtureFile.delete() }
                    val api = IdentityApi(identityClient(context), BuildConfig.IDENTITY_ENDPOINT)
                    val initial = IdentitySession(api, vault)
                    val firstAccount = fixture.getJSONObject("first")
                    initial.accept(firstAccount)
                    assertEquals("android-restore-a@example.test", initial.call("status").getString("email"))
                    initial.lock()
                    assertTrue(runCatching { initial.call("status") }.exceptionOrNull() is IdentityFailure)
                    val restored = IdentitySession(api, IdentityVault(context))
                    restored.restore()
                    assertEquals("android-restore-a@example.test", restored.call("status").getString("email"))
                    val stale = runCatching { api.post("status", bearer = firstAccount.getString("access")) }.exceptionOrNull()
                    assertEquals(401, (stale as? IdentityFailure)?.code)
                    restored.call("logout")
                    restored.forget()
                    assertTrue(!IdentityVault(context).hasSession)
                    restored.accept(fixture.getJSONObject("second"))
                    assertEquals("android-restore-b@example.test", restored.call("status").getString("email"))
                    restored.call("logout")
                    restored.forget()
                }
            }
        } finally {
            vault.clear()
        }
    }
}
