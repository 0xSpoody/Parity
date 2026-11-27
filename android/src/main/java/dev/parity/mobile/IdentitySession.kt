package dev.parity.mobile

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import okhttp3.ConnectionPool
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.security.KeyStore
import java.util.concurrent.TimeUnit
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

internal class IdentityFailure(val code: Int) : Exception()

internal fun identityClient(context: Context): OkHttpClient = fixtureClient(context).newBuilder()
    .connectionPool(ConnectionPool(2, 3, TimeUnit.SECONDS))
    .retryOnConnectionFailure(false).build()

internal class IdentityApi(private val client: OkHttpClient, private val origin: String) {
    suspend fun post(operation: String, body: JSONObject = JSONObject(), bearer: String? = null): JSONObject =
        withContext(Dispatchers.IO) {
            val request = Request.Builder().url("$origin/v1/identity/$operation")
                .post(body.toString().toRequestBody("application/json".toMediaType()))
                .apply { bearer?.let { header("Authorization", "Bearer $it") } }.build()
            client.newCall(request).execute().use { reply ->
                if (!reply.isSuccessful) throw IdentityFailure(reply.code)
                JSONObject(reply.body?.string().orEmpty())
            }
        }
}

internal class IdentityVault(context: Context) {
    private val preferences = context.getSharedPreferences("identity_vault_v1", Context.MODE_PRIVATE)
    private val name = "parity_identity_session_v1"
    private val store = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
    val hasSession: Boolean get() = preferences.contains("encrypted")

    @Suppress("DEPRECATION")
    private fun key(create: Boolean): SecretKey {
        (store.getKey(name, null) as? SecretKey)?.let { return it }
        check(create && !hasSession)
        val policy = KeyGenParameterSpec.Builder(name, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
            .setBlockModes(KeyProperties.BLOCK_MODE_GCM).setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
            .setKeySize(256).setUserAuthenticationRequired(true)
        if (android.os.Build.VERSION.SDK_INT >= 30) {
            policy.setUserAuthenticationParameters(300, KeyProperties.AUTH_DEVICE_CREDENTIAL or KeyProperties.AUTH_BIOMETRIC_STRONG)
        } else {
            policy.setUserAuthenticationValidityDurationSeconds(300)
        }
        return KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore").run {
            init(policy.build())
            generateKey()
        }
    }

    fun read(): String {
        val data = Base64.decode(preferences.getString("encrypted", null), Base64.NO_WRAP)
        require(data.size == 12 + 64 + 16)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, key(false), GCMParameterSpec(128, data, 0, 12))
        cipher.updateAAD(name.toByteArray())
        val plain = cipher.doFinal(data, 12, data.size - 12)
        return try { plain.toString(Charsets.US_ASCII) } finally { plain.fill(0) }
    }

    fun write(refresh: String) {
        // Erase the previous digest before attempting a write. Retrying a stale
        // refresh value after an unknown result would trigger family revocation.
        clear()
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, key(true))
        cipher.updateAAD(name.toByteArray())
        val bytes = refresh.toByteArray(Charsets.US_ASCII)
        val encrypted = try { cipher.iv + cipher.doFinal(bytes) } finally { bytes.fill(0) }
        check(preferences.edit().putString("encrypted", Base64.encodeToString(encrypted, Base64.NO_WRAP)).commit())
    }

    fun clear() { check(preferences.edit().remove("encrypted").commit()) }
}

internal class IdentitySession(private val api: IdentityApi, private val vault: IdentityVault) {
    private val gate = Mutex()
    private var access: String? = null
    private var refresh: String? = null
    private var accessDeadline = 0L

    suspend fun accept(tokens: JSONObject) = gate.withLock { install(tokens) }

    suspend fun restore() = gate.withLock {
        refresh = withContext(Dispatchers.IO) { vault.read() }
        rotate()
    }

    suspend fun forget() = gate.withLock { forgetLocked() }

    suspend fun lock() = gate.withLock { access = null; refresh = null }

    suspend fun bearer(): String = gate.withLock {
        if (access != null && android.os.SystemClock.elapsedRealtime() >= accessDeadline) rotate()
        "Bearer " + (access ?: throw IdentityFailure(401))
    }

    suspend fun call(operation: String, body: JSONObject = JSONObject()): JSONObject = gate.withLock {
        if (access != null && android.os.SystemClock.elapsedRealtime() >= accessDeadline) rotate()
        val session = access ?: throw IdentityFailure(401)
        try {
            api.post(operation, body, session)
        } catch (denied: IdentityFailure) {
            if (denied.code != 401 || operation !in setOf("status", "devices", "watchlists")) throw denied
            rotate()
            api.post(operation, body, access)
        }
    }

    private suspend fun install(tokens: JSONObject) {
        val next = tokens.getString("refresh")
        try {
            withContext(Dispatchers.IO) { vault.write(next) }
        } catch (unavailable: android.security.keystore.UserNotAuthenticatedException) {
            // Keep this session only in memory until a subsequent native unlock.
            withContext(Dispatchers.IO) { vault.clear() }
        }
        refresh = next
        access = tokens.getString("access")
        accessDeadline = android.os.SystemClock.elapsedRealtime() + (tokens.getLong("expires_in") - 1) * 1000
    }

    private suspend fun rotate() {
        val previous = refresh ?: throw IdentityFailure(401)
        withContext(Dispatchers.IO) { vault.clear() }
        try {
            install(api.post("refresh", JSONObject().put("challenge", previous)))
        } catch (cancelled: CancellationException) {
            access = null
            refresh = null
            throw cancelled
        } catch (_: Exception) {
            forgetLocked()
            throw IdentityFailure(401)
        }
    }

    private suspend fun forgetLocked() {
        access = null
        refresh = null
        withContext(Dispatchers.IO) { vault.clear() }
    }
}
