package dev.parity.mobile

import android.content.Context
import com.google.protobuf.ByteString
import java.math.BigInteger
import java.net.InetAddress
import java.nio.ByteBuffer
import java.security.KeyStore
import java.security.cert.CertificateFactory
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.ConnectionSpec
import okhttp3.Dns
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString as SocketBytes
import okio.ByteString.Companion.toByteString
import parity.gateway.v1.GatewayWire as Wire

private const val MAX_FRAME = 128 * 1024
private const val MAX_SELECTORS = 200

internal fun fixtureClient(context: Context): OkHttpClient {
    val keyStore = KeyStore.getInstance(KeyStore.getDefaultType()).apply {
        load(null)
        context.assets.open("fixture_ca.pem").use {
            setCertificateEntry("disposable fixture", CertificateFactory.getInstance("X.509").generateCertificate(it))
        }
    }
    val manager = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm()).apply { init(keyStore) }
        .trustManagers.single() as X509TrustManager
    val ssl = SSLContext.getInstance("TLSv1.3").apply { init(null, arrayOf(manager), null) }
    return OkHttpClient.Builder().connectionSpecs(listOf(ConnectionSpec.MODERN_TLS))
        .dns(object : Dns {
            override fun lookup(hostname: String): List<InetAddress> {
                require(hostname == "localhost") { "fixture origin is fixed" }
                return listOf(InetAddress.getByAddress(byteArrayOf(127, 0, 0, 1)))
            }
        })
        .sslSocketFactory(ssl.socketFactory, manager).followRedirects(false).followSslRedirects(false)
        .callTimeout(5, TimeUnit.SECONDS).connectTimeout(3, TimeUnit.SECONDS).pingInterval(5, TimeUnit.SECONDS)
        .build()
}

internal fun UUID.bytes(): ByteString = ByteString.copyFrom(ByteBuffer.allocate(16).putLong(mostSignificantBits).putLong(leastSignificantBits).array())
internal fun ByteString.uuid(): UUID {
    require(size() == 16)
    val buffer = asReadOnlyByteBuffer()
    return UUID(buffer.long, buffer.long).also { require(it != UUID(0, 0)) }
}

data class Select(val key: ListingKey, val field: Int, val timeframe: Int = 0) {
    fun wire(scope: MarketScope): Wire.Selector = Wire.Selector.newBuilder().setInstrument(key.instrument.bytes())
        .setListing(key.listing?.bytes() ?: ByteString.EMPTY).setProvider(scope.provider.bytes()).setDataset(scope.dataset.bytes())
        .setStream(scope.stream).setField(field).setTimeframe(timeframe).build()
}

data class MarketRow(
    val priceScale: Int = 0,
    val sizeScale: Int = 0,
    val quote: Wire.Quote? = null,
    val stat: Wire.Statistics? = null,
    val bids: List<Wire.Level> = emptyList(),
    val asks: List<Wire.Level> = emptyList(),
    val hasBook: Boolean = false,
    val stale: Boolean = true,
) {
    val updatedAt: Instant? get() = quote?.takeIf { it.hasReceived() }?.received?.instant()
    val change: BigInteger? get() = stat?.takeIf { it.hasChange() && it.fresh }?.change?.let { FinancialText.wide(it.high, it.low) }
}

enum class ConnectionState(val status: String) {
    Offline("Disconnected"), Connecting("Connecting"), Live("Live fixture"), Retrying("Refreshing snapshot"),
    Background("Updates paused"), Unavailable("Fixture unavailable"), Denied("Session denied"),
}

internal data class Applied(val snapshot: Boolean, val rows: Map<ListingKey, MarketRow>, val chart: List<ChartChange> = emptyList())

/** Decode and apply one bounded gateway session in wire order before publishing. */
internal class MarketDecoder(private val scope: MarketScope, private val desired: Set<Select>) {
    private var epoch: Pair<UUID, UUID>? = null
    private var catalogVersion = 0L
    private var sequence = 0uL
    private var watermark = 0uL
    private var dictionary = emptyMap<Int, Pair<Select, Wire.Dictionary>>()
    private val rows = HashMap<ListingKey, MarketRow>()

    fun apply(bytes: ByteArray): Applied {
        require(bytes.isNotEmpty() && bytes.size <= MAX_FRAME)
        val frame = Wire.Envelope.parseFrom(bytes)
        val connection = frame.instance.uuid() to frame.connection.uuid()
        require(frame.version == 1 && frame.catalogGeneration.uuid() == scope.generation)
        require(epoch == null || (connection == epoch && frame.catalogVersion == catalogVersion))
        val initial = frame.kind == 1
        require(frame.revision == 1L && frame.watermark.toULong() >= watermark)
        if (initial) {
            require(epoch == null && frame.sequence == 0L && frame.dictionaryCount == desired.size && frame.recordsCount <= desired.size * 2)
            val selectors = desired.associateBy { it.wire(scope) }
            val byKey = HashMap<Int, Pair<Select, Wire.Dictionary>>(frame.dictionaryCount)
            val unique = HashSet<Select>(frame.dictionaryCount)
            for (definition in frame.dictionaryList) {
                val match = selectors[definition.selector] ?: error("unexpected selector")
                require(definition.key != 0 && unique.add(match) && definition.priceScale in 0..18 &&
                    definition.quantityScale in 0..18 && definition.tick > 0 && definition.step > 0 && definition.hasSeries() == (match.field == 4))
                require(byKey.put(definition.key, match to definition) == null)
            }
            dictionary = byKey
            epoch = connection
            catalogVersion = frame.catalogVersion
        } else {
            require(epoch != null && frame.kind == 2 && frame.dictionaryCount == 0 && frame.recordsCount in 1..128)
            require(sequence != ULong.MAX_VALUE && frame.sequence.toULong() == sequence + 1uL) { "gateway sequence gap" }
        }
        val changed = LinkedHashMap<ListingKey, MarketRow>()
        val chart = ArrayList<ChartChange>(2)
        if (initial) {
            for ((selector, definition) in dictionary.values) {
                if (selector.field == 4) continue
                val seed = MarketRow(priceScale = definition.priceScale, sizeScale = definition.quantityScale)
                val previous = changed.putIfAbsent(selector.key, seed)
                require(previous == null || previous == seed)
            }
        }
        for (record in frame.recordsList) {
            val row = Wire.Record.parseFrom(record)
            val (selector, definition) = dictionary[row.key] ?: error("unknown dictionary key")
            if (selector.field == 4) {
                chart += row.chartChange(scope.generation, selector, definition)
                continue
            }
            val previous = changed[selector.key] ?: rows.getValue(selector.key)
            val next = when (row.dataCase) {
                Wire.Record.DataCase.QUOTE -> {
                    require(selector.field == 1 && row.quote.freshness in 1..4)
                    if (row.quote.hasReceived()) row.quote.received.instant()
                    previous.copy(quote = row.quote, stale = row.quote.freshness != 2)
                }
                Wire.Record.DataCase.STATISTICS -> {
                    require(selector.field == 3)
                    previous.copy(stat = row.statistics)
                }
                Wire.Record.DataCase.BOOK -> {
                    require(selector.field == 2)
                    book(previous, row.book, initial)
                }
                Wire.Record.DataCase.STATUS -> {
                    // A complete replacement or subsequent valid update can restore this field.
                    require(row.status.code in 1..13)
                    when (selector.field) {
                        1 -> previous.copy(stale = true)
                        2 -> previous.copy(hasBook = false, bids = emptyList(), asks = emptyList())
                        3 -> previous.copy(stat = null)
                        else -> error("unsubscribed field")
                    }
                }
                else -> error("unsupported or unsubscribed event")
            }
            changed[selector.key] = next
        }
        rows.putAll(changed)
        sequence = frame.sequence.toULong()
        watermark = frame.watermark.toULong()
        return Applied(initial, changed, chart)
    }

    private fun book(row: MarketRow, book: Wire.Book, initial: Boolean): MarketRow {
        if (book.mode != 0) {
            require(book.mode in 1..65 && book.bidsCount <= 64 && book.asksCount <= 64 && book.changesCount == 0)
            require(book.bidsList.all { it.quantity > 0 } && book.asksList.all { it.quantity > 0 })
            require(book.bidsList.zipWithNext().all { (a, b) -> a.price > b.price } &&
                book.asksList.zipWithNext().all { (a, b) -> a.price < b.price })
            return row.copy(bids = book.bidsList, asks = book.asksList, hasBook = true)
        }
        require(!initial && row.hasBook && book.changesCount in 1..16 && book.bidsCount == 0 && book.asksCount == 0)
        val bids = row.bids.associateByTo(sortedMapOf(reverseOrder<Long>())) { it.price }
        val asks = row.asks.associateByTo(sortedMapOf<Long, Wire.Level>()) { it.price }
        for (change in book.changesList) {
            require(change.hasLevel() && change.level.quantity >= 0)
            val side = if (change.ask) asks else bids
            if (change.level.quantity == 0L) side.remove(change.level.price) else side[change.level.price] = change.level
        }
        require(bids.size <= 64 && asks.size <= 64)
        return row.copy(bids = bids.values.toList(), asks = asks.values.toList())
    }
}

internal class FixtureMarket(private val client: OkHttpClient) {
    /** Callback hands off bounded bytes. The coroutine owns decode order and restores the snapshot. */
    suspend fun stream(scope: MarketScope, desired: Set<Select>, apply: suspend (Applied, Long) -> Unit) {
        require(desired.isNotEmpty() && desired.size <= MAX_SELECTORS)
        val inbox = Channel<SocketBytes>(capacity = 24)
        val command = Wire.Command.newBuilder().setVersion(1).setRevision(1)
            .addAllSelectors(desired.map { it.wire(scope) }).build().toByteArray().toByteString()
        require(command.size <= 24 * 1024)
        val socket = client.newWebSocket(Request.Builder().url(MARKET_URL).header("Authorization", FIXTURE_AUTH).build(),
            object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    if (!webSocket.send(command)) inbox.close(IllegalStateException("subscription could not be sent"))
                }
                override fun onMessage(webSocket: WebSocket, bytes: SocketBytes) {
                    if (bytes.size > MAX_FRAME || inbox.trySend(bytes).isFailure) {
                        inbox.close(IllegalStateException("gateway receive bound or gap"))
                        webSocket.cancel()
                    }
                }
                override fun onMessage(webSocket: WebSocket, text: String) {
                    inbox.close(IllegalStateException("unexpected text frame"))
                    webSocket.cancel()
                }
                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) { inbox.close() }
                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) { inbox.close() }
                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    inbox.close(if (response?.code == 401) FixtureError(401, "unauthorized") else t)
                }
            })
        try {
            val decoder = MarketDecoder(scope, desired)
            val packet = withTimeoutOrNull(8_000) { inbox.receive() } ?: error("subscription snapshot expired")
            val started = System.nanoTime()
            val initial = decoder.apply(packet.toByteArray())
            check(initial.snapshot)
            apply(initial, System.nanoTime() - started)
            while (true) {
                val next = withTimeoutOrNull(8_000) { inbox.receive() } ?: error("market data connection idle")
                val decodeStart = System.nanoTime()
                apply(decoder.apply(next.toByteArray()), System.nanoTime() - decodeStart)
            }
        } finally {
            inbox.cancel()
            socket.cancel()
        }
    }
}
