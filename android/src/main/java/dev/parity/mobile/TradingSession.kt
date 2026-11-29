package dev.parity.mobile

import android.content.Context
import android.os.SystemClock
import android.util.Log
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import java.util.UUID
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject

internal fun operation(name: String, vararg entries: Pair<String, Any?>): JSONObject =
    JSONObject().put("operation", name).apply { entries.forEach { (key, value) -> put(key, value) } }

internal fun JSONObject.text(key: String): String? = if (isNull(key)) null else getString(key)
private fun JSONObject.uuid(key: String): UUID = UUID.fromString(getString(key))
private inline fun <T> JSONArray.rows(parse: (JSONObject) -> T): List<T> = List(length()) { parse(getJSONObject(it)) }
internal fun label(code: String) = code.replace('_', ' ').replaceFirstChar(Char::uppercase)

internal data class Instruction(val type: String, val product: String, val validity: String) {
    val limit get() = type == "limit" || type == "stop_limit"
    val trigger get() = type == "stop_market" || type == "stop_limit"
    fun wire() = JSONObject().put("order_type", type).put("product", product).put("validity", validity)
    companion object {
        fun read(o: JSONObject) = Instruction(o.getString("order_type"), o.getString("product"), o.getString("validity"))
    }
}
internal data class Ticket(
    val specification: UUID, val publication: Long, val currency: UUID, val priceScale: Int, val quantityScale: Int,
    val tick: BigInteger, val lot: BigInteger, val max: BigInteger, val signed: Boolean,
    val enabled: Boolean, val choices: List<Instruction>,
) {
    companion object {
        fun read(o: JSONObject) = Ticket(o.uuid("specification"), o.getLong("publication"), o.uuid("currency"),
            o.getInt("price_scale"), o.getInt("quantity_scale"), BigInteger(o.getString("tick")),
            BigInteger(o.getString("lot")), BigInteger(o.getString("maximum")), o.getBoolean("signed_prices"),
            o.getBoolean("orders_enabled"), o.getJSONArray("choices").rows(Instruction::read))
    }
}

internal data class TradeOrder(
    val id: UUID, val key: ListingKey, val version: Long, val status: String, val quality: String, val side: String,
    val instruction: Instruction, val quantity: BigDecimal, val filled: BigDecimal, val limit: BigDecimal?,
    val trigger: BigDecimal?, val lot: BigDecimal, val tick: BigDecimal, val signed: Boolean,
    val accepted: Boolean, val pending: Boolean, val priceScale: Int, val quantityScale: Int,
) {
    val terminal get() = status in setOf("filled", "canceled", "expired", "rejected")
    val uncertain get() = quality in setOf("unknown", "incomplete", "conflicted")
    val actionable get() = !terminal && !pending && !uncertain && status != "unreported"
    val heading get() = when (status) {
        "unreported" -> "Pending dispatch"
        "registered" -> "Broker acknowledged"
        "working" -> if (accepted) "Exchange accepted" else "Working"
        "partial" -> "Partially filled"
        "filled" -> "Fully filled"
        "canceled" -> "Cancelled"
        else -> label(status)
    }
    companion object {
        fun read(o: JSONObject): TradeOrder {
            val price = o.getInt("price_scale")
            val quantity = o.getInt("quantity_scale")
            fun n(key: String, scale: Int) = o.text(key)?.let { BigDecimal(BigInteger(it), scale) }
            return TradeOrder(o.uuid("id"), ListingKey(o.uuid("instrument"), o.uuid("listing")), o.getLong("version"),
                o.getString("status"), o.getString("quality"), o.getString("side"), Instruction.read(o.getJSONObject("instruction")),
                requireNotNull(n("quantity", quantity)), requireNotNull(n("filled", quantity)),
                n("limit", price), n("trigger", price), requireNotNull(n("lot", quantity)), requireNotNull(n("tick", price)),
                o.getBoolean("signed_prices"), o.getBoolean("exchange_accepted"), o.getBoolean("action_pending"), price, quantity)
        }
    }
}

internal data class TradeEvent(val id: UUID, val sequence: Long, val kind: String, val recorded: Instant, val order: UUID? = null, val claim: UUID? = null) {
    companion object {
        fun read(o: JSONObject) = TradeEvent(o.uuid("id"), o.getLong("sequence"), o.getString("kind"),
            Instant.parse(o.getString("recorded_at")), o.text("order")?.let(UUID::fromString), o.text("claim")?.let(UUID::fromString))
    }
}

internal data class TradeCommand(val key: UUID, val order: UUID, val state: String, val disposition: String?, val accepted: Instant, val dispatch: Instant?) {
    val heading get() = when (state) {
        "accepted" -> "Durably accepted locally. Pending dispatch."
        "armed" -> "Dispatch attempted"
        "unknown" -> "Unknown external outcome. Reconciliation pending."
        "escalated" -> "Unknown external outcome. Reconciliation needs review."
        "denied" -> "Command rejected"
        else -> "Command resolved"
    }
    companion object {
        fun read(o: JSONObject): TradeCommand {
            val r = o.getJSONObject("receipt")
            return TradeCommand(o.uuid("key"), r.uuid("order"), o.getString("state"), o.text("disposition"),
                Instant.parse(r.getString("accepted_at")), o.text("armed_at")?.let(Instant::parse))
        }
    }
}

internal data class AccountView(val observed: Instant, val balances: List<Balance>, val positions: List<Position>, val holdings: List<Holding>) {
    data class Balance(val currency: UUID, val funds: String?, val margin: String?, val used: String?, val requirement: String?)
    data class Position(val product: String, val currency: UUID, val quantity: BigDecimal)
    data class Holding(val currency: UUID, val quantity: String)
    companion object {
        fun read(o: JSONObject): AccountView {
            fun JSONObject.number(key: String): BigDecimal? = optJSONObject(key)?.let {
                BigDecimal(BigInteger(it.getString("coefficient")), it.getInt("scale"))
            }
            return AccountView(Instant.parse(o.getString("observed_at")),
                o.getJSONArray("balances").rows { Balance(it.uuid("currency"), it.number("available_funds")?.toPlainString(),
                    it.number("available_margin")?.toPlainString(), it.number("utilized_margin")?.toPlainString(),
                    it.number("margin_requirement")?.toPlainString()) },
                o.getJSONArray("positions").rows { Position(it.getString("product"), it.uuid("currency"), requireNotNull(it.number("quantity"))) },
                o.getJSONArray("holdings").rows { Holding(it.uuid("currency"), requireNotNull(it.number("quantity")).toPlainString()) })
        }
    }
}

internal data class TradeFill(val id: UUID, val price: BigDecimal, val quantity: BigDecimal, val at: Instant)
internal data class Credentials(val account: UUID, val generation: UUID, val lease: String, val slot: Int, val expires: Long)
internal data class TradingState(
    val available: Boolean = false, val slot: Int? = null, val message: String? = null,
    val orders: List<TradeOrder> = emptyList(), val commands: List<TradeCommand> = emptyList(),
    val pending: Boolean = false, val canRetry: Boolean = false, val online: Boolean = false,
    val moreOrders: Boolean = false,
)

internal class TradingSession(context: Context, private val api: FixtureApi?, private val scope: CoroutineScope) {
    suspend fun logos(ids: List<UUID>): Map<UUID, LogoRefs> = api?.logos(ids).orEmpty()
    private val prefs = context.getSharedPreferences("synthetic_execution_v1", Context.MODE_PRIVATE)
    private val state = MutableStateFlow(TradingState())
    val values = state.asStateFlow()
    @Volatile private var auth: Credentials? = null
    private var slot: Int? = prefs.getInt("slot", -1).takeIf { it in 0..1 }
    private var job: Job? = null
    private var mutationJob: Job? = null
    private var active = false
    private var epoch = 0L
    private var pages = 1
    private var actionUsed = false
    private val journalLock = Any()
    @Volatile private var journalEpoch = 0L

    fun foreground(value: Boolean) {
        if (active == value) return
        active = value
        if (value) start() else {
            job?.cancel()
            state.update { it.copy(online = false) }
        }
    }

    fun select(next: Int) {
        if (slot == next && auth != null) return
        changeScope(next)
    }

    fun logout() = changeScope(null)

    private fun changeScope(next: Int?) {
        val old = auth
        epoch++
        auth = null
        slot = next
        pages = 1
        actionUsed = false
        resetJournal(next)
        job?.cancel()
        mutationJob?.cancel()
        state.value = TradingState(available = state.value.available)
        // Pending payloads are retained only for process recovery within the same signed-in scope.
        scope.launch { if (old != null) try { call(operation("logout"), old) } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Exception) { } }
        if (active) start()
    }

    fun loadMore() { pages = (pages + 1).coerceAtMost(4) }

    private fun start() {
        job?.cancel()
        val own = epoch
        job = scope.launch {
            val client = api ?: return@launch
            while (active && own == epoch) {
                try {
                    val health = client.health()
                    if (!health.execution) {
                        auth = null
                        state.value = TradingState()
                        break
                    }
                    state.update { it.copy(available = true) }
                    val useSlot = slot ?: break
                    if (auth == null) {
                        val doc = client.execution(operation("login", "slot" to useSlot), null) as JSONObject
                        check(doc.getBoolean("synthetic"))
                        auth = Credentials(doc.uuid("account"), health.generation, doc.getString("session"), useSlot,
                            SystemClock.elapsedRealtime() + doc.getLong("expires_in") * 1000)
                    }
                    val lease = checkNotNull(auth)
                    if (lease.generation != health.generation) throw FixtureError(401, "session_unavailable")
                    state.update { it.copy(slot = useSlot, canRetry = saved(lease) != null, message = null) }
                    read(lease)
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (failure: Exception) {
                    if ((failure as? FixtureError)?.code == 401 || auth?.let { it.expires <= SystemClock.elapsedRealtime() } == true) {
                        epoch++
                        auth = null
                        slot = null
                        actionUsed = false
                        mutationJob?.cancel()
                        resetJournal(null)
                        state.value = TradingState(available = true, message = "Trading session expired. Select an account to sign in.")
                        break
                    }
                    state.update { it.copy(online = false, message = "Execution unavailable. Checking for recovery.") }
                    delay(800)
                }
            }
        }
    }

    private suspend fun call(request: JSONObject, lease: Credentials): Any =
        requireNotNull(api).execution(request, lease.lease)

    private suspend fun read(lease: Credentials) {
        var repeat = 0
        while (active && auth === lease) {
            if (SystemClock.elapsedRealtime() >= lease.expires) throw FixtureError(401, "session_unavailable")
            val claimed = (call(operation("claim"), lease) as JSONArray).rows(TradeEvent::read)
            for (event in claimed) {
                val order = requireNotNull(event.order)
                val journal = "delivered-${lease.generation}-${lease.account}-$order"
                val last = prefs.getString(journal, null)?.split(':', limit = 2)
                var sequence = last?.firstOrNull()?.toLongOrNull() ?: 0
                var id = last?.getOrNull(1)
                while (event.sequence > sequence + 1) {
                    val missed = events(order, sequence, lease)
                    val before = sequence
                    for (entry in missed) {
                        if (entry.sequence >= event.sequence) break
                        if (entry.sequence != sequence + 1) break
                        if (!record(journal, entry, lease)) return
                        sequence = entry.sequence
                        id = entry.id.toString()
                    }
                    if (sequence == before) break
                }
                if (event.sequence > sequence + 1) continue
                if (event.sequence == sequence + 1) {
                    if (!record(journal, event, lease)) return
                    sequence = event.sequence
                    id = event.id.toString()
                }
                if (sequence == event.sequence && id == event.id.toString()) {
                    call(operation("ack", "event" to event.id, "claim" to event.claim), lease)
                }
            }
            if (claimed.isNotEmpty() || repeat % 5 == 0) {
                val found = ArrayList<TradeOrder>()
                var more = false
                for (page in 0 until pages) {
                    val chunk = (call(operation("orders", "after" to found.lastOrNull()?.id), lease) as JSONArray).rows(TradeOrder::read)
                    found += chunk
                    more = chunk.size == 32
                    if (!more) break
                }
                val commands = commands(null, lease)
                saved(lease)?.let { pending ->
                    if (commands.any { it.key == pending.uuid("key") }) clearSaved(lease)
                }
                state.update { it.copy(orders = found.distinctBy(TradeOrder::id), commands = commands, online = true,
                    moreOrders = more && pages < 4, canRetry = saved(lease) != null) }
            }
            repeat++
            delay(if (claimed.isEmpty()) 220 else 30)
        }
    }

    private suspend fun record(key: String, event: TradeEvent, lease: Credentials): Boolean {
        val stored = persist(key, "${event.sequence}:${event.id}", lease)
        if (!stored) return false
        Log.i("ParityFixturePerf", "execution_record_to_model_ms=${Instant.now().toEpochMilli() - event.recorded.toEpochMilli()}")
        return true
    }

    private fun resetJournal(next: Int?) = synchronized(journalLock) {
        journalEpoch++
        prefs.edit().clear().also { if (next != null) it.putInt("slot", next) }.apply()
    }

    private suspend fun persist(key: String, value: String, lease: Credentials): Boolean {
        if (auth !== lease) return false
        val epoch = journalEpoch
        val stored = withContext(Dispatchers.IO) {
            synchronized(journalLock) {
                epoch == journalEpoch && prefs.edit().putString(key, value).commit()
            }
        }
        return auth === lease && stored
    }

    suspend fun ticket(key: ListingKey): Ticket = scoped { lease ->
        Ticket.read(call(operation("ticket", "instrument" to key.instrument, "listing" to requireNotNull(key.listing)), lease) as JSONObject)
    }

    suspend fun account(key: ListingKey): AccountView = scoped { lease ->
        val reply = call(operation("account", "listing" to requireNotNull(key.listing)), lease) as JSONObject
        check(reply.uuid("account") == lease.account && reply.getString("source") == "synthetic_broker")
        AccountView.read(reply)
    }

    suspend fun portfolio(query: JSONObject): JSONObject = scoped { lease ->
        val reply = call(operation("portfolio", "query" to query), lease) as JSONObject
        require(reply.getInt("version") == 1)
        if (reply.has("account")) {
            require(reply.uuid("account") == lease.account && reply.uuid("generation") == lease.generation)
        }
        reply
    }

    suspend fun portfolioStream(
        epoch: UUID, after: Long, market: Long, consume: suspend (JSONObject) -> Unit,
    ) = scoped { lease ->
        requireNotNull(api).portfolioStream(lease.lease, epoch, after, market) { reply ->
            if (auth !== lease) throw CancellationException("scope changed")
            consume(reply)
        }
    }

    suspend fun events(order: UUID, after: Long): List<TradeEvent> = scoped { events(order, after, it) }
    private suspend fun events(order: UUID, after: Long, lease: Credentials): List<TradeEvent> =
        (call(operation("events", "order" to order, "after" to after), lease) as JSONArray).rows(TradeEvent::read)

    suspend fun fills(order: TradeOrder): List<TradeFill> = scoped { lease ->
        (call(operation("fills", "order" to order.id), lease) as JSONArray).rows {
            TradeFill(it.uuid("id"), BigDecimal(BigInteger(it.getString("price")), order.priceScale),
                BigDecimal(BigInteger(it.getString("quantity")), order.quantityScale), Instant.parse(it.getString("effective_at")))
        }
    }

    private suspend fun commands(key: UUID?, lease: Credentials): List<TradeCommand> =
        (call(operation("commands", "key" to key), lease) as JSONArray).rows(TradeCommand::read)

    private suspend fun <T> scoped(query: suspend (Credentials) -> T): T {
        val lease = auth ?: throw FixtureError(401, "session_unavailable")
        val value = query(lease)
        if (auth !== lease) throw CancellationException("scope changed")
        return value
    }

    private fun storageKey(lease: Credentials) = "pending-${lease.generation}-${lease.account}"
    private fun saved(lease: Credentials): JSONObject? = prefs.getString(storageKey(lease), null)?.let(::JSONObject)
    private fun clearSaved(lease: Credentials) { prefs.edit().remove(storageKey(lease)).apply() }

    fun submit(action: JSONObject): Boolean {
        val lease = auth ?: return false
        if (!state.value.online || actionUsed || state.value.pending || saved(lease) != null) return false
        val request = operation("mutate", "key" to UUID.randomUUID(), "generation" to lease.generation, "action" to action)
        actionUsed = true
        mutation(request, lease, isRecovery = false)
        return true
    }

    fun recover() {
        val lease = auth ?: return
        val request = saved(lease) ?: return
        if (!state.value.pending) mutation(request, lease, isRecovery = true)
    }

    private fun mutation(request: JSONObject, lease: Credentials, isRecovery: Boolean) {
        state.update { it.copy(pending = true, message = "Submitting") }
        mutationJob = scope.launch {
            val started = System.nanoTime()
            var retry = false
            try {
                if (!isRecovery) {
                    check(persist(storageKey(lease), request.toString(), lease)) { "could not persist fixture command" }
                }
                if (auth !== lease) return@launch
                val receipt = if (isRecovery) commands(request.uuid("key"), lease).firstOrNull() else null
                if (receipt == null) call(request, lease)
                if (auth === lease) {
                    clearSaved(lease)
                    state.update { it.copy(message = "Durably accepted locally. Check Orders for dispatch and broker status.") }
                    Log.i("ParityFixturePerf", "command_local_receipt_ns=${System.nanoTime() - started}")
                }
            } catch (cancelled: CancellationException) { throw cancelled }
            catch (failure: Exception) {
                if (auth === lease) {
                    val error = failure as? FixtureError
                    retry = error == null || error.code in setOf(401, 429, 503) || error.kind == "unknown_outcome"
                    if (!retry) clearSaved(lease)
                    val message = when {
                        error?.code == 429 -> "Execution is busy. Retry this command from Orders."
                        retry -> "Command outcome unavailable. Recover the original command from Orders."
                        else -> "Command refused: ${label(error?.kind.orEmpty())}"
                    }
                    state.update { it.copy(message = message) }
                }
            } finally {
                if (auth === lease) {
                    actionUsed = false
                    state.update { it.copy(pending = false, canRetry = retry && saved(lease) != null) }
                }
            }
        }
    }
}

internal fun terms(quantity: String, limit: String?, trigger: String?): JSONObject = JSONObject()
    .put("quantity", quantity).put("limit", limit).put("trigger", trigger)

internal fun exact(input: String, scale: Int, increment: BigInteger, signed: Boolean, maximum: BigInteger? = null): String? {
    if (input.length !in 1..39 || !input.matches(Regex("-?[0-9]+(?:\\.[0-9]+)?"))) return null
    return runCatching {
        val value = BigDecimal(input).setScale(scale)
        require((signed || value.signum() > 0) && value.unscaledValue().remainder(increment) == BigInteger.ZERO)
        require(maximum == null || value.unscaledValue() <= maximum)
        require(value.unscaledValue().bitLength() < 64)
        value.toPlainString()
    }.getOrNull()
}
