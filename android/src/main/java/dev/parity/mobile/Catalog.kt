package dev.parity.mobile

import java.math.BigDecimal
import java.math.BigInteger
import java.math.RoundingMode
import java.nio.ByteBuffer
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.UUID
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.withContext
import okhttp3.Call
import okhttp3.Callback
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.OkHttpClient
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import org.json.JSONObject
import parity.gateway.v1.GatewayWire
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

data class ListingKey(val instrument: UUID, val listing: UUID?) {
    val stable: String get() = "$instrument/${listing ?: "reference"}"

    companion object {
        fun parse(raw: String): ListingKey {
            val (instrument, listing) = raw.split('/', limit = 2)
            return ListingKey(UUID.fromString(instrument), listing.takeUnless { it == "reference" }?.let(UUID::fromString))
        }
    }
}

data class Asset(
    val key: ListingKey,
    val name: String,
    val symbol: String,
    val kind: String,
    val venue: String?,
    val venueId: String?,
    val segment: String?,
    val segmentId: String?,
    val currency: String?,
    val timezone: String?,
    val status: String,
    val referenceOnly: Boolean,
    val live: Boolean,
    val tick: String?,
    val step: String?,
    val expiry: String?,
    val strike: String?,
    val right: String?,
    val lot: String?,
    val multiplier: String?,
    val underlying: String?,
    val logos: LogoRefs? = null,
)

data class SearchFilter(val query: String = "", val kind: String? = null, val venue: String? = null, val segment: String? = null)
data class CatalogPage(val assets: List<Asset>, val cursor: String?, val partial: Boolean, val generation: UUID)
data class MarketScope(val generation: UUID, val provider: UUID, val dataset: UUID, val stream: Int, val execution: Boolean = false)

private fun JSONObject.optional(key: String): String? = if (isNull(key)) null else getString(key)

private fun JSONObject.asset() = Asset(
    ListingKey(UUID.fromString(getString("instrument")), optional("listing")?.let(UUID::fromString)),
    getString("name"), getString("symbol"), getString("kind"), optional("venue"), optional("venue_id"),
    optional("segment"), optional("segment_id"), optional("currency"), optional("timezone"), getString("status"),
    getBoolean("reference_only"), getBoolean("live"), optional("tick"), optional("step"), optional("expiry"),
    optional("strike"), optional("right"), optional("lot"), optional("multiplier"), optional("underlying"),
    optJSONObject("logos")?.let(LogoRefs::read),
)

class FixtureError(val code: Int, val kind: String) : Exception(kind)

/** Shared loopback mobile protocol. The identity client supplies a real bearer per call. */
class FixtureApi(
    private val client: OkHttpClient,
    private val base: String = CATALOG_URL,
    private val authorization: suspend () -> String = { FIXTURE_AUTH },
) {
    suspend fun health(): MarketScope {
        val body = get("health")
        val execution = body.getString("execution")
        check(body.getBoolean("synthetic") && execution in setOf("disabled", "fixture")) { "unsupported fixture" }
        if (body.getString("catalog") != "current") throw FixtureError(503, "stale_catalog")
        return MarketScope(UUID.fromString(body.getString("generation")), UUID.fromString(body.getString("source")),
            UUID.fromString(body.getString("dataset")), body.getInt("stream"), execution == "fixture")
    }

    suspend fun search(filter: SearchFilter, cursor: String?): CatalogPage {
        val body = get("search", mapOf("q" to filter.query, "kind" to filter.kind, "venue" to filter.venue,
            "segment" to filter.segment, "cursor" to cursor))
        val rows = body.getJSONArray("rows")
        require(rows.length() <= 64)
        return CatalogPage(List(rows.length()) { rows.getJSONObject(it).asset() }, body.optional("cursor"),
            body.getBoolean("partial"), UUID.fromString(body.getString("generation")))
    }

    suspend fun detail(key: ListingKey): Pair<Asset, UUID> {
        val body = get("instruments/${key.instrument}", mapOf("listing" to key.listing?.toString()))
        val row = body.getJSONObject("row").asset()
        check(row.key == key) { "fixture returned a different listing" }
        return row to UUID.fromString(body.getString("generation"))
    }

    internal suspend fun logos(instruments: List<UUID>): Map<UUID, LogoRefs> {
        if (instruments.isEmpty()) return emptyMap()
        require(instruments.size <= 64)
        val rows = get("logos", mapOf("ids" to instruments.joinToString(","))).getJSONObject("logos")
        return instruments.mapNotNull { id -> rows.optJSONObject(id.toString())?.let { id to LogoRefs.read(it) } }.toMap()
    }

    internal suspend fun get(path: String, query: Map<String, String?> = emptyMap(), maxBytes: Long = 65_536): JSONObject =
        transfer(path, query, maxBytes, null, null) as JSONObject

    internal suspend fun execution(operation: JSONObject, session: String?): Any =
        transfer("execution", emptyMap(), 65_536, operation, session)

    internal suspend fun watchlist(id: String, change: JSONObject? = null): List<Asset> {
        val safeId = UUID.fromString(id)
        val rows = (transfer("watchlists/$safeId", emptyMap(), 65_536, change, null) as JSONObject).getJSONArray("rows")
        return List(rows.length()) { rows.getJSONObject(it).asset() }
    }

    internal suspend fun portfolioStream(
        lease: String?, epoch: UUID, after: Long, market: Long, consume: suspend (JSONObject) -> Unit,
    ) {
        val id = UUID.randomUUID().toString()
        val url = "$base/portfolio/stream".toHttpUrl().newBuilder()
            .addQueryParameter("epoch", epoch.toString()).addQueryParameter("after", after.toString())
            .addQueryParameter("market", market.toString()).build()
        val stream = Channel<JSONObject>(4)
        val request = Request.Builder().url(url).header("Authorization", authorization())
            .header("X-Request-ID", id).apply { lease?.let { header("X-Fixture-Session", it) } }.build()
        val call = client.newCall(request)
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: java.io.IOException) { stream.close(e) }
            override fun onResponse(call: Call, response: Response) {
                response.use {
                    val result = runCatching {
                        if (!response.isSuccessful) throw FixtureError(response.code, "portfolio_stream")
                        val source = requireNotNull(response.body).source()
                        while (!source.exhausted()) {
                            val record = JSONObject(source.readUtf8LineStrict(65_536))
                            require(record.getInt("version") == 1 && record.getString("request_id") == id)
                            if (record.has("status")) throw FixtureError(record.getInt("status"), "portfolio_stream")
                            if (stream.trySend(record.getJSONObject("data")).isFailure) {
                                throw java.io.IOException("portfolio stream consumer overflow")
                            }
                        }
                    }
                    stream.close(result.exceptionOrNull())
                }
            }
        })
        try {
            for (record in stream) consume(record)
        } finally {
            stream.cancel()
            withContext(NonCancellable + Dispatchers.IO) { call.cancel() }
        }
    }

    private suspend fun transfer(path: String, query: Map<String, String?>, maxBytes: Long, operation: JSONObject?, session: String?): Any {
        val bearer = authorization()
        return suspendCancellableCoroutine { continuation ->
        val endpoint = "$base/$path".toHttpUrl().newBuilder().apply {
            query.forEach { (key, value) -> if (value != null) addQueryParameter(key, value) }
        }.build()
        val id = UUID.randomUUID().toString()
        val request = Request.Builder().url(endpoint).header("Authorization", bearer).header("X-Request-ID", id)
        if (operation != null) {
            val document = if (path == "execution") JSONObject().put("version", 1).put("request_id", id)
                .put("request", operation) else operation
            request.post(document.toString().toRequestBody("application/json".toMediaType()))
        }
        if (session != null) request.header("X-Fixture-Session", session)
        val call = client.newCall(request.build())
        continuation.invokeOnCancellation { call.cancel() }
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: java.io.IOException) { continuation.resumeWithException(e) }
            override fun onResponse(call: Call, response: Response) {
                response.use {
                    val result = runCatching {
                        val source = response.body?.source() ?: error("empty fixture reply")
                        require(!source.request(maxBytes + 1)) { "fixture reply exceeds bound" }
                        val reply = JSONObject(source.readUtf8())
                        require(reply.getInt("version") == 1 && reply.getString("request_id") == id)
                        val data = reply.get("data")
                        if (!response.isSuccessful) throw FixtureError(response.code, (data as JSONObject).getString("error"))
                        data
                    }
                    result.fold(continuation::resume, continuation::resumeWithException)
                }
            }
        })
        }
    }
}

internal const val CATALOG_URL = "https://localhost:8791/mobile/v1"
internal const val MARKET_URL = "wss://localhost:8790/gateway/v1"
internal const val FIXTURE_AUTH = "Bearer parity-android-disposable-fixture-session-v1"

object FinancialText {
    fun scaled(coefficient: Long?, scale: Int): String = coefficient?.let { BigDecimal.valueOf(it, scale).toPlainString() } ?: "—"

    fun wide(high: Long, low: Long): BigInteger = BigInteger(ByteBuffer.allocate(16).putLong(high).putLong(low).array())

    fun percent(change: BigInteger?, denominator: Long?): String? {
        if (change == null || denominator == null || denominator <= 0) return null
        return BigDecimal(change).movePointRight(2).divide(BigDecimal.valueOf(denominator), 2, RoundingMode.HALF_EVEN)
            .toPlainString() + "%"
    }

    fun time(stamp: Instant?, timezone: String?): String {
        if (stamp == null) return "—"
        val zone = timezone?.let(ZoneId::of) ?: ZoneId.of("UTC")
        return DateTimeFormatter.ofPattern("dd MMM HH:mm:ss z").withZone(zone).format(stamp)
    }
}

internal fun GatewayWire.Stamp.instant(): Instant {
    require(nanos in 0..999_999_999)
    return Instant.ofEpochSecond(seconds, nanos.toLong())
}
