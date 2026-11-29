package dev.parity.mobile

import android.app.KeyguardManager
import android.content.Intent
import android.hardware.biometrics.BiometricManager.Authenticators.BIOMETRIC_STRONG
import android.hardware.biometrics.BiometricManager.Authenticators.DEVICE_CREDENTIAL
import android.hardware.biometrics.BiometricPrompt
import android.os.Build
import android.os.Bundle
import android.os.CancellationSignal
import android.os.SystemClock
import android.view.WindowManager
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.background
import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.unit.dp
import androidx.credentials.ClearCredentialStateRequest
import androidx.credentials.CredentialManager
import androidx.credentials.CustomCredential
import androidx.credentials.GetCredentialRequest
import androidx.lifecycle.lifecycleScope
import com.google.android.libraries.identity.googleid.GetSignInWithGoogleOption
import com.google.android.libraries.identity.googleid.GoogleIdTokenCredential
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import org.json.JSONArray
import org.json.JSONObject
import java.io.IOException
import java.util.UUID

class IdentityActivity : ComponentActivity() {
    private lateinit var vault: IdentityVault
    private lateinit var api: IdentityApi
    private lateinit var session: IdentitySession
    private lateinit var financial: FixtureApi
    private var locked by mutableStateOf(true)
    private var active by mutableStateOf(false)
    private var ready by mutableStateOf(false)
    private var unlockMessage by mutableStateOf("")
    private var lastActivity = 0L
    private var backgroundAt = 0L
    private var prompt by mutableStateOf<CancellationSignal?>(null)
    private var credentialPrompt by mutableStateOf(false)

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
        if (BuildConfig.IDENTITY_ENDPOINT.isEmpty()) { finish(); return }
        vault = IdentityVault(this)
        val transport = identityClient(this)
        api = IdentityApi(transport, BuildConfig.IDENTITY_ENDPOINT)
        session = IdentitySession(api, vault)
        financial = FixtureApi(transport, "${BuildConfig.IDENTITY_ENDPOINT}/mobile/v1", session::bearer)
        val appearance = AppearanceStore(this)
        setContent {
            val dark = when (appearance.appearance) {
                Appearance.Dark -> true
                Appearance.Light -> false
                Appearance.System -> isSystemInDarkTheme()
            }
            ParityTheme(dark, appearance.reduceMotion) {
                if (locked) IdentityPage("Unlock Parity") {
                    if (unlockMessage.isNotEmpty()) Text(unlockMessage)
                    ActionLabel("Unlock with this device", ::unlock, solid = true, enabled = prompt == null && !credentialPrompt)
                }
                else IdentityFlow(api, session, financial, ready, ::googleToken, ::clearGoogle) { ready = it }
            }
        }
        lifecycleScope.launch {
            while (true) {
                delay(1000)
                if (active && !locked && SystemClock.elapsedRealtime() - lastActivity >= 180_000) lock()
            }
        }
    }

    override fun onResume() {
        super.onResume()
        if (!locked && backgroundAt != 0L && SystemClock.elapsedRealtime() - backgroundAt >= 30_000) lock()
        active = true
        if (locked && unlockMessage.isEmpty() && !credentialPrompt && prompt == null) unlock()
    }

    override fun onPause() {
        active = false
        backgroundAt = SystemClock.elapsedRealtime()
        super.onPause()
    }

    override fun onUserInteraction() {
        lastActivity = SystemClock.elapsedRealtime()
        super.onUserInteraction()
    }

    private fun lock() {
        locked = true
        ready = false
        unlockMessage = ""
        lifecycleScope.launch { session.lock() }
    }

    @Suppress("DEPRECATION")
    private fun unlock() {
        if (prompt != null || credentialPrompt) return
        val manager = getSystemService(KeyguardManager::class.java)
        if (!manager.isDeviceSecure) {
            unlockMessage = "Set a screen lock in Android Settings, then return to Parity."
            return
        }
        if (Build.VERSION.SDK_INT < 30) {
            val intent = manager.createConfirmDeviceCredentialIntent("Unlock Parity", "Use your Android screen lock")
                ?: return
            credentialPrompt = true
            startActivityForResult(intent, 29)
            return
        }
        val signal = CancellationSignal()
        prompt = signal
        BiometricPrompt.Builder(this).setTitle("Unlock Parity")
            .setAllowedAuthenticators(BIOMETRIC_STRONG or DEVICE_CREDENTIAL)
            .build().authenticate(signal, mainExecutor, object : BiometricPrompt.AuthenticationCallback() {
                override fun onAuthenticationSucceeded(result: BiometricPrompt.AuthenticationResult) {
                    prompt = null
                    nativeUnlocked()
                }
                override fun onAuthenticationError(errorCode: Int, errString: CharSequence) {
                    prompt = null
                    unlockMessage = "Unlock was unavailable or cancelled."
                }
            })
    }

    @Deprecated("Native credential fallback is used only on API 29")
    @Suppress("DEPRECATION")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (requestCode != 29) return
        credentialPrompt = false
        if (resultCode == RESULT_OK) nativeUnlocked() else unlockMessage = "Unlock was cancelled."
    }

    private fun nativeUnlocked() {
        lifecycleScope.launch {
            if (vault.hasSession) {
                try {
                    session.restore()
                    ready = true
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (_: Exception) {
                    session.forget()
                    ready = false
                }
            }
            lastActivity = SystemClock.elapsedRealtime()
            locked = false
        }
    }

    private suspend fun googleToken(nonce: String): String {
        val option = GetSignInWithGoogleOption.Builder(BuildConfig.IDENTITY_GOOGLE_AUDIENCE).setNonce(nonce).build()
        val credential = CredentialManager.create(this).getCredential(this,
            GetCredentialRequest.Builder().addCredentialOption(option).build()).credential
        check(credential is CustomCredential && credential.type == GoogleIdTokenCredential.TYPE_GOOGLE_ID_TOKEN_CREDENTIAL)
        return GoogleIdTokenCredential.createFrom(credential.data).idToken
    }

    private suspend fun clearGoogle() {
        try {
            CredentialManager.create(this).clearCredentialState(ClearCredentialStateRequest())
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Exception) {
            // Local Parity credentials have already been cleared.
        }
    }
}

private enum class IdentityStep(val title: String) {
    Login("Welcome to Parity"), Register("Create an account"), Verify("Verify your email"),
    Reset("Reset your password"), Change("Choose a new password"), Enroll("Set up an authenticator"),
    Otp("Authenticator code"), Recover("Recover your account"), Codes("Save your recovery codes"),
    Home("Parity"), Security("Security and devices")
}

private data class IdentityFinancialRow(val instrument: UUID, val name: String, val text: String)

@Composable
private fun IdentityPage(title: String, content: @Composable ColumnScope.() -> Unit) {
    Column(Modifier.fillMaxSize().background(LocalParityColors.current.canvas).safeDrawingPadding().imePadding()
        .verticalScroll(rememberScrollState()).padding(horizontal = 24.dp, vertical = 24.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text(title, style = MaterialTheme.typography.headlineMedium)
        content()
    }
}

@Composable
private fun IdentityField(label: String, value: String, change: (String) -> Unit, secret: Boolean = false) {
    OutlinedTextField(value, change, Modifier.fillMaxWidth(), label = { Text(label) }, singleLine = true,
        visualTransformation = if (secret) PasswordVisualTransformation() else VisualTransformation.None,
        keyboardOptions = KeyboardOptions(keyboardType = if (secret) KeyboardType.Password else KeyboardType.Text))
}

@Composable
private fun IdentityFlow(
    api: IdentityApi, session: IdentitySession, financial: FixtureApi, ready: Boolean,
    google: suspend (String) -> String, clearGoogle: suspend () -> Unit, setReady: (Boolean) -> Unit,
) {
    var step by remember { mutableStateOf(if (ready) IdentityStep.Home else IdentityStep.Login) }
    var email by remember { mutableStateOf("") }
    var password by remember { mutableStateOf("") }
    var code by remember { mutableStateOf("") }
    var ticket by remember { mutableStateOf("") }
    var setup by remember { mutableStateOf("") }
    var error by remember { mutableStateOf("") }
    var busy by remember { mutableStateOf(false) }
    var codes by remember { mutableStateOf(emptyList<String>()) }
    var devices by remember { mutableStateOf(emptyList<JSONObject>()) }
    var status by remember { mutableStateOf(JSONObject()) }
    var workspace by remember { mutableStateOf("Market") }
    var showWatchlists by remember { mutableStateOf(false) }
    var watchlists by remember { mutableStateOf(emptyList<JSONObject>()) }
    var watchlistName by remember { mutableStateOf("") }
    var financialRows by remember { mutableStateOf(emptyList<IdentityFinancialRow>()) }
    var marketRows by remember { mutableStateOf(emptyList<Asset>()) }
    var selectedWatchlist by remember { mutableStateOf<String?>(null) }
    var watchlistItems by remember { mutableStateOf(emptyList<Asset>()) }
    val device = remember { (Build.MANUFACTURER + " " + Build.MODEL).take(80) }
    val scope = rememberCoroutineScope()
    fun go(next: IdentityStep) {
        code = ""
        password = ""
        error = ""
        step = next
    }
    suspend fun end() {
        session.forget()
        ticket = ""
        setup = ""
        email = ""
        devices = emptyList()
        codes = emptyList()
        status = JSONObject()
        workspace = "Market"
        showWatchlists = false
        watchlists = emptyList()
        watchlistName = ""
        financialRows = emptyList()
        marketRows = emptyList()
        selectedWatchlist = null
        watchlistItems = emptyList()
        setReady(false)
        go(IdentityStep.Login)
        clearGoogle()
    }
    fun run(block: suspend () -> Unit) {
        if (busy) return
        busy = true
        error = ""
        scope.launch {
            try {
                block()
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (failure: IdentityFailure) {
                error = when (failure.code) {
                    400 -> "Check the entered details and password requirements."
                    401 -> "The request was denied or expired."
                    429 -> "Too many attempts. Try again later."
                    else -> "The identity service is temporarily unavailable."
                }
            } catch (failure: FixtureError) {
                financialRows = emptyList()
                marketRows = emptyList()
                watchlistItems = emptyList()
                error = if (failure.code in 401..403) "Financial access is unavailable for this session."
                    else "The financial service is temporarily unavailable."
            } catch (_: IOException) {
                error = "Cannot connect to the identity service."
            } catch (_: Exception) {
                error = "The request could not be completed."
            } finally {
                busy = false
            }
        }
    }
    fun body(vararg values: Pair<String, Any>) = JSONObject().apply { values.forEach { put(it.first, it.second) } }
    fun list(values: JSONArray) = List(values.length()) { values.getJSONObject(it) }
    fun showCodes(response: JSONObject) {
        val list = response.getJSONArray("recovery_codes")
        codes = List(list.length()) { list.getString(it) }
        go(IdentityStep.Codes)
    }
    fun beginEnrollment(response: JSONObject) {
        ticket = response.getString("challenge")
        setup = response.getString("setup_uri")
        go(IdentityStep.Enroll)
    }
    suspend fun primary(response: JSONObject) {
        ticket = response.getString("challenge")
        if (response.getString("next") == "enroll") beginEnrollment(api.post("mfa-start", body("challenge" to ticket)))
        else go(IdentityStep.Otp)
    }
    suspend fun readSecurity() {
        status = session.call("status")
        devices = list(session.call("devices").getJSONArray("devices"))
        go(IdentityStep.Security)
    }
    suspend fun readWatchlists() {
        watchlists = list(session.call("watchlists").getJSONArray("watchlists"))
        showWatchlists = true
    }
    suspend fun readWorkspace() {
        financialRows = emptyList()
        when (workspace) {
            "Market" -> marketRows = financial.search(SearchFilter(), null).assets
            "Trade" -> {
                val result = financial.execution(body("operation" to "orders"), null) as JSONArray
                financialRows = list(result).map { row ->
                    val order = TradeOrder.read(row)
                    IdentityFinancialRow(order.key.instrument, "", "${label(order.status)} · ${order.filled.toPlainString()} filled")
                }
            }
            "Portfolio" -> {
                val snapshot = financial.execution(body("operation" to "portfolio", "query" to body("kind" to "snapshot")), null) as JSONObject
                val result = financial.execution(body("operation" to "portfolio", "query" to
                    body("kind" to "holdings", "revision" to snapshot.getLong("revision"))), null) as JSONObject
                financialRows = list(result.getJSONArray("rows")).map { row ->
                    val quantity = row.getJSONObject("quantity")
                    val amount = java.math.BigDecimal(java.math.BigInteger(quantity.getString("coefficient")), quantity.getInt("scale"))
                    val symbol = row.optString("symbol")
                    val instrument = UUID.fromString(row.getJSONObject("key").getString("instrument"))
                    IdentityFinancialRow(instrument, symbol, "$symbol · ${amount.toPlainString()}")
                }
            }
        }
    }
    IdentityPage(step.title) {
        if (error.isNotEmpty()) Text(error, color = LocalParityColors.current.negative)
        if (busy) Text("Working…")
        if (step in setOf(IdentityStep.Login, IdentityStep.Register, IdentityStep.Reset))
            IdentityField("Email", email, { email = it })
        if (step in setOf(IdentityStep.Login, IdentityStep.Verify, IdentityStep.Change))
            IdentityField("Password", password, { password = it }, secret = true)
        if (step in setOf(IdentityStep.Verify, IdentityStep.Change, IdentityStep.Enroll, IdentityStep.Otp, IdentityStep.Recover)) {
            val label = when (step) {
                IdentityStep.Verify, IdentityStep.Change -> "Code from your email"
                IdentityStep.Recover -> "Recovery code"
                else -> "Six-digit authenticator code"
            }
            IdentityField(label, code, { code = it }, secret = true)
        }
        when (step) {
            IdentityStep.Login -> {
                ActionLabel("Sign in", { run { primary(api.post("login", body("email" to email, "password" to password))) } }, solid = true, enabled = !busy)
                if (BuildConfig.IDENTITY_GOOGLE_AUDIENCE.isNotEmpty()) ActionLabel("Sign in with Google", { run {
                    val nonce = api.post("google-nonce").getString("challenge")
                    primary(api.post("google", body("challenge" to nonce, "assertion" to google(nonce))))
                } }, enabled = !busy)
                ActionLabel("Create an account", { go(IdentityStep.Register) }, enabled = !busy)
                ActionLabel("Forgot password", { go(IdentityStep.Reset) }, enabled = !busy)
            }
            IdentityStep.Register, IdentityStep.Reset -> {
                ActionLabel("Send email", { run {
                    val register = step == IdentityStep.Register
                    api.post(if (register) "register" else "reset", body("email" to email))
                    go(if (register) IdentityStep.Verify else IdentityStep.Change)
                } }, solid = true, enabled = !busy)
            }
            IdentityStep.Verify, IdentityStep.Change -> {
                Text("If the address is eligible, you’ll receive a one-time code. Use 15 or more characters for your password.")
                ActionLabel("Continue", { run {
                    val register = step == IdentityStep.Verify
                    val response = api.post(if (register) "verify" else "reset-confirm", body("challenge" to code.trim(), "password" to password))
                    if (register) primary(response) else go(IdentityStep.Login)
                } }, solid = true, enabled = !busy)
            }
            IdentityStep.Enroll -> {
                Text("Add the setup key below to your authenticator, then enter its current code.")
                Text(android.net.Uri.parse(setup).getQueryParameter("secret").orEmpty(), style = MaterialTheme.typography.bodyLarge)
                ActionLabel("Verify authenticator", { run {
                    val result = api.post("mfa-confirm", body("challenge" to ticket, "code" to code.trim(), "device" to device))
                    session.accept(result.getJSONObject("tokens"))
                    ticket = ""
                    setup = ""
                    setReady(true)
                    showCodes(result)
                } }, solid = true, enabled = !busy)
            }
            IdentityStep.Otp -> {
                ActionLabel("Verify code", { run {
                    session.accept(api.post("otp", body("challenge" to ticket, "code" to code.trim(), "device" to device)))
                    ticket = ""
                    setReady(true)
                    go(IdentityStep.Home)
                } }, solid = true, enabled = !busy)
                ActionLabel("Use a recovery code", { go(IdentityStep.Recover) }, enabled = !busy)
            }
            IdentityStep.Recover -> ActionLabel("Continue recovery", { run {
                val restricted = api.post("recover", body("challenge" to ticket, "code" to code.trim())).getString("challenge")
                beginEnrollment(api.post("mfa-start", body("challenge" to restricted, "recovery" to true)))
            } }, solid = true, enabled = !busy)
            IdentityStep.Codes -> {
                Text("Store these one-time codes somewhere only you can access.")
                codes.forEach { Text(it, style = MaterialTheme.typography.bodyMedium) }
                ActionLabel("I saved my recovery codes", { codes = emptyList(); go(IdentityStep.Home) }, solid = true)
            }
            IdentityStep.Home -> {
                Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                    listOf("Market", "Trade", "Portfolio").forEach { label ->
                        Segment(label, workspace == label, {
                            if (!busy) {
                                workspace = label
                                showWatchlists = false
                                financialRows = emptyList()
                                marketRows = emptyList()
                            }
                        })
                    }
                }
                if (workspace == "Market") {
                    ActionLabel("Watchlists", { run { readWatchlists() } }, enabled = !busy)
                    if (showWatchlists) {
                        if (watchlists.isEmpty()) Text("No watchlists")
                        watchlists.forEach { item ->
                            ActionLabel(item.getString("name"), { run {
                                val target = item.getString("id")
                                watchlistItems = financial.watchlist(target)
                                selectedWatchlist = target
                            } }, enabled = !busy)
                            ActionLabel("Delete watchlist", { run {
                                session.call("watchlist-delete", body("target" to item.getString("id")))
                                selectedWatchlist = null
                                watchlistItems = emptyList()
                                readWatchlists()
                            } }, enabled = !busy)
                        }
                        selectedWatchlist?.let { target ->
                            watchlistItems.forEach { item ->
                                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                                    InstrumentLogo(item.name, item.logos)
                                    Text(item.symbol)
                                }
                                ActionLabel("Remove ${item.symbol}", { run {
                                    watchlistItems = financial.watchlist(target, body("listing" to
                                        requireNotNull(item.key.listing).toString(), "add" to false))
                                } }, enabled = !busy)
                            }
                        }
                        if (watchlists.size < 5) {
                            IdentityField("Watchlist name", watchlistName, { watchlistName = it })
                            ActionLabel("Create watchlist", { run {
                                session.call("watchlist-create", body("name" to watchlistName))
                                watchlistName = ""
                                readWatchlists()
                            } }, enabled = !busy)
                        }
                    }
                }
                ActionLabel("Load $workspace", { run { readWorkspace() } }, enabled = !busy)
                marketRows.forEach { row ->
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        InstrumentLogo(row.name, row.logos)
                        Text(row.symbol)
                    }
                    val target = selectedWatchlist
                    val listing = row.key.listing
                    if (target != null && listing != null && watchlistItems.none { it.key == row.key }) {
                        ActionLabel("Add ${row.symbol} to watchlist", { run {
                            watchlistItems = financial.watchlist(target, body("listing" to listing.toString(), "add" to true))
                        } }, enabled = !busy)
                    }
                }
                val logos = BatchLogos(remember(financialRows) { financialRows.map { it.instrument } }, financial::logos)
                financialRows.forEach { row ->
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        InstrumentLogo(row.name, logos[row.instrument])
                        Text(row.text)
                    }
                }
                ActionLabel("Security and devices", { run { readSecurity() } }, enabled = !busy)
                ActionLabel("Sign out", { run { try { session.call("logout") } finally { end() } } }, enabled = !busy)
            }
            IdentityStep.Security -> {
                Text(status.optString("email"))
                Text(if (status.optBoolean("mfa")) "Authenticator enabled" else "Authenticator unavailable")
                devices.forEach { entry ->
                    Text(entry.getString("device") + if (entry.getBoolean("current")) " · This device" else "")
                    Text("Active " + entry.getString("last_active").take(10) + " · Added " + entry.getString("created_at").take(10))
                    if (!entry.getBoolean("current")) ActionLabel("Sign out device", { run {
                        session.call("revoke-device", body("target" to entry.getString("id")))
                        readSecurity()
                    } }, enabled = !busy)
                }
                IdentityField("Fresh authenticator code", code, { code = it }, secret = true)
                ActionLabel("Replace authenticator", { run { beginEnrollment(session.call("mfa-replace", body("code" to code.trim()))) } }, enabled = !busy)
                ActionLabel("Regenerate recovery codes", { run { showCodes(session.call("recovery-regenerate", body("code" to code.trim()))) } }, enabled = !busy)
                if (BuildConfig.IDENTITY_GOOGLE_AUDIENCE.isNotEmpty()) {
                    if (!status.optBoolean("google")) ActionLabel("Link Google and sign in again", { run {
                        val nonce = session.call("google-link-nonce").getString("challenge")
                        session.call("google-link", body("challenge" to nonce, "assertion" to google(nonce), "code" to code.trim()))
                        end()
                    } }, enabled = !busy)
                    else if (status.optBoolean("password")) ActionLabel("Unlink Google and sign in again", { run {
                        session.call("google-unlink", body("code" to code.trim()))
                        end()
                    } }, enabled = !busy)
                }
                ActionLabel("Sign out all devices", { run { session.call("revoke-all"); end() } }, enabled = !busy)
                ActionLabel("Done", { go(IdentityStep.Home) }, enabled = !busy)
            }
        }
        if (step in setOf(IdentityStep.Register, IdentityStep.Verify, IdentityStep.Reset, IdentityStep.Change,
                IdentityStep.Enroll, IdentityStep.Otp, IdentityStep.Recover))
            ActionLabel("Back to sign in", { ticket = ""; setup = ""; go(IdentityStep.Login) }, enabled = !busy)
    }
}
