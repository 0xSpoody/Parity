package dev.parity.mobile

import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import java.util.UUID
import kotlinx.coroutines.CancellationException
import org.json.JSONObject

@Composable
internal fun TradingAccounts(trading: TradingSession, state: TradingState) {
    if (!state.available) {
        Text("Execution disabled in this fixture")
        return
    }
    Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
        (0..1).forEach { slot ->
            FilterChip(state.slot == slot, { trading.select(slot) }, label = { Text(if (slot == 0) "Account A" else "Account B") },
                modifier = Modifier.testTag("trade-account-$slot"))
        }
        if (state.slot != null) TextButton(trading::logout) { Text("Sign out") }
    }
    if (state.message != null) Text(state.message, style = MaterialTheme.typography.bodySmall)
}

@Composable
internal fun OrdersScreen(trading: TradingSession) {
    val state by trading.values.collectAsStateWithLifecycle()
    var filter by remember { mutableStateOf("Open") }
    var chosen by remember(state.slot) { mutableStateOf<UUID?>(null) }
    val selected = state.orders.firstOrNull { it.id == chosen }
    Text("Orders", style = MaterialTheme.typography.headlineMedium)
    TradingAccounts(trading, state)
    if (state.slot == null) return
    if (state.canRetry) TextButton(trading::recover, enabled = !state.pending) { Text("Recover original command") }
    Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
        listOf("Open", "Completed", "Other", "Commands").forEach {
            FilterChip(filter == it, { filter = it }, label = { Text(it) })
        }
    }
    LazyColumn(verticalArrangement = Arrangement.spacedBy(10.dp), contentPadding = PaddingValues(bottom = 18.dp)) {
        if (filter == "Commands") {
            items(state.commands, key = TradeCommand::key) { command ->
                Surface(Modifier.fillMaxWidth().clickable { chosen = command.order }, shape = MaterialTheme.shapes.medium) {
                    Column(Modifier.padding(12.dp)) {
                        Text(command.heading)
                        Text("Accepted ${command.accepted}", style = MaterialTheme.typography.labelSmall)
                        command.dispatch?.let { Text("Dispatch attempted $it", style = MaterialTheme.typography.labelSmall) }
                        command.disposition?.let { Text(label(it), style = MaterialTheme.typography.labelSmall) }
                    }
                }
            }
        } else {
            val orders = when(filter) {
                "Completed" -> state.orders.filter { it.status == "filled" }
                "Other" -> state.orders.filter { it.terminal && it.status != "filled" }
                else -> state.orders.filterNot(TradeOrder::terminal)
            }
            if (orders.isEmpty()) item { Text(if (state.online) "No orders" else "Waiting for execution state") }
            items(orders, key = TradeOrder::id) { order ->
                Surface(Modifier.fillMaxWidth().clickable { chosen = order.id }.testTag("trade-order"), shape = MaterialTheme.shapes.medium) {
                    Column(Modifier.padding(12.dp)) { OrderSummary(order) }
                }
            }
        }
        if (state.moreOrders) item { TextButton(trading::loadMore) { Text("Load more orders") } }
    }
    if (selected != null && state.slot != null) OrderDetails(trading, selected, state.online && !state.pending) { chosen = null }
}

@Composable
private fun OrderSummary(order: TradeOrder) {
    Text("${label(order.side)} ${order.quantity.toPlainString()} / ${label(order.instruction.type)}", style = MaterialTheme.typography.titleMedium)
    Text("${order.heading} / ${order.filled.toPlainString()} filled")
    Text("${label(order.instruction.product)} / ${order.instruction.validity.uppercase()}",
        style = MaterialTheme.typography.bodySmall)
    if (order.pending) Text("Command pending")
    if (order.uncertain) Text("External state uncertain. Reconciliation pending.")
}

@Composable
internal fun TradeControls(asset: Asset, trading: TradingSession, content: @Composable (List<TradeMarker>) -> Unit) {
    val state by trading.values.collectAsStateWithLifecycle()
    var side by remember(asset.key, state.slot) { mutableStateOf<String?>(null) }
    var selected by remember(asset.key, state.slot) { mutableStateOf<UUID?>(null) }
    var account by remember(asset.key, state.slot) { mutableStateOf<AccountView?>(null) }
    var accountError by remember(asset.key, state.slot) { mutableStateOf(false) }
    var expanded by remember(asset.key, state.slot) { mutableStateOf(false) }
    var exit by remember(asset.key, state.slot) { mutableStateOf<AccountView.Position?>(null) }
    val active = state.slot != null && state.online
    val orders = remember(asset.key, state.orders) { state.orders.filter { it.key == asset.key } }
    var markers by remember(asset.key, state.slot) { mutableStateOf(emptyList<TradeMarker>()) }
    LaunchedEffect(active, orders, expanded) {
        if (!active) {
            account = null
            markers = emptyList()
            return@LaunchedEffect
        }
        val all = ArrayList<TradeMarker>()
        orders.take(12).forEach { order ->
            if (!order.terminal) {
                order.limit?.let { all.add(TradeMarker(it, if (order.uncertain) "Uncertain limit" else if (order.pending) "Pending limit" else "Limit", subdued = order.uncertain || order.pending)) }
                order.trigger?.let { all.add(TradeMarker(it, if (order.uncertain) "Uncertain trigger" else "Stop trigger", subdued = true)) }
            }
            if (order.filled.signum() > 0) {
                readOrNull { trading.fills(order) }?.takeLast(4)?.forEach {
                    all.add(TradeMarker(it.price, if (order.side == "buy") "Buy fill" else "Sell fill", it.at))
                }
            }
        }
        markers = all.toList()
    }
    LaunchedEffect(active, orders, expanded) {
        if (!active || !expanded || asset.key.listing == null) return@LaunchedEffect
        account = readOrNull { trading.account(asset.key) }
        accountError = account == null
    }
    if (state.available && asset.key.listing != null) {
        if (state.slot == null) TradingAccounts(trading, state)
        else {
            Row(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                Button({ side = "buy" }, enabled = active && !state.pending, modifier = Modifier.testTag("trade-buy")) { Text("Buy") }
                OutlinedButton({ side = "sell" }, enabled = active && !state.pending, modifier = Modifier.testTag("trade-sell")) { Text("Sell") }
                TextButton({ expanded = !expanded }) { Text(if (expanded) "Hide balances" else "Positions and funds") }
            }
            state.message?.let { Text(it, style = MaterialTheme.typography.bodySmall) }
            if (expanded && !active) Text("Broker observations unavailable")
            if (expanded && accountError && active) Text("Broker observations unavailable for this listing")
            if (expanded) account?.let { report ->
                Text("Synthetic broker / ${report.observed}", style = MaterialTheme.typography.bodySmall)
                report.balances.forEach {
                    Text("Currency ${it.currency}")
                    Text("Available funds ${it.funds ?: "Unavailable"} / Available margin ${it.margin ?: "Unavailable"}")
                    Text("Utilized margin ${it.used ?: "Unavailable"} / Requirement ${it.requirement ?: "Unavailable"}")
                }
                if (report.positions.isEmpty()) Text("No reported positions in this listing")
                report.positions.forEach {
                    Text("${label(it.product)} position ${it.quantity.toPlainString()} / ${it.currency}")
                    TextButton({ exit = it }, enabled = active && !state.pending) { Text("Review exit") }
                }
                if (report.holdings.isEmpty()) Text("No reported holdings in this listing")
                report.holdings.forEach { Text("Holding ${it.quantity} / ${it.currency}") }
            }
            orders.filterNot(TradeOrder::terminal).take(8).forEach { order ->
                TextButton({ selected = order.id }) { Text("${label(order.side)} ${order.quantity.toPlainString()} / ${order.heading}") }
            }
        }
    }
    content(if (active) markers else emptyList())
    side?.takeIf { active }?.let { OrderTicket(trading, asset, it, null) { side = null } }
    exit?.takeIf { active }?.let { OrderTicket(trading, asset, if (it.quantity.signum() > 0) "sell" else "buy", it) { exit = null } }
    orders.firstOrNull { it.id == selected }?.let { OrderDetails(trading, it, active && !state.pending) { selected = null } }
}

@Composable
private fun OrderTicket(trading: TradingSession, asset: Asset, side: String, exit: AccountView.Position?, close: () -> Unit) {
    var ticket by remember { mutableStateOf<Ticket?>(null) }
    var failed by remember { mutableStateOf(false) }
    var type by remember { mutableStateOf(if (exit != null) "market" else "limit") }
    var product by remember { mutableStateOf(exit?.product) }
    var validity by remember { mutableStateOf(if (exit != null) "ioc" else "day") }
    var quantity by remember { mutableStateOf(exit?.quantity?.abs()?.toPlainString().orEmpty()) }
    var limit by remember { mutableStateOf("") }
    var trigger by remember { mutableStateOf("") }
    LaunchedEffect(asset.key) {
        ticket = readOrNull { trading.ticket(asset.key) }
        failed = ticket == null
    }
    val spec = ticket
    val choice = spec?.choices?.firstOrNull { it.type == type && it.product == product && it.validity == validity }
    val q = spec?.let { exact(quantity, it.quantityScale, it.lot, false, it.max) }
    val l = spec?.takeIf { choice?.limit == true }?.let { exact(limit, it.priceScale, it.tick, it.signed) }
    val t = spec?.takeIf { choice?.trigger == true }?.let { exact(trigger, it.priceScale, it.tick, it.signed) }
    val valid = spec?.enabled == true && choice != null && q != null && (!choice.limit || l != null) &&
        (!choice.trigger || t != null) && (exit == null || q.toBigDecimal() <= exit.quantity.abs())
    AlertDialog(onDismissRequest = close,
        title = { Text(if (exit != null) "Exit ${asset.symbol}" else "${label(side)} ${asset.symbol}") },
        text = {
            Column(Modifier.heightIn(max = 430.dp).verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                when {
                    failed -> Text("Execution is unavailable for this listing or session.")
                    spec == null -> LinearProgressIndicator(Modifier.fillMaxWidth())
                    else -> {
                        if (exit == null) {
                            Choice("Order type", label(type), spec.choices.map(Instruction::type).distinct()) {
                                type = it; product = null; validity = "day"
                            }
                            Choice("Product", product?.let(::label) ?: "Select", spec.choices.filter { it.type == type }.map(Instruction::product).distinct()) {
                                product = it
                            }
                            Choice("Validity", validity.uppercase(), spec.choices.filter { it.type == type && it.product == product }.map(Instruction::validity).distinct()) {
                                validity = it
                            }
                        } else Text("Market IOC / ${label(exit.product)} / observed ${exit.quantity.toPlainString()}")
                        ExactField("Quantity", quantity, { quantity = it }, q)
                        if (type in listOf("limit", "stop_limit")) ExactField("Limit price", limit, { limit = it }, l)
                        if (type in listOf("stop_market", "stop_limit")) ExactField("Trigger price", trigger, { trigger = it }, t)
                        Text("Lot ${java.math.BigDecimal(spec.lot,spec.quantityScale)} / Tick ${java.math.BigDecimal(spec.tick,spec.priceScale)}")
                        Text("Quote currency ${asset.currency ?: spec.currency} / Publication ${spec.publication}")
                        if (l != null && q != null && asset.multiplier == null) {
                            Text("Indicative order value ${l.toBigDecimal().multiply(q.toBigDecimal()).toPlainString()} ${asset.currency.orEmpty()}")
                        }
                        if (!spec.enabled) Text("Order placement disabled")
                        if (choice == null && product != null) Text("This combination is unavailable")
                    }
                }
            }
        },
        confirmButton = {
            TextButton({
                val instruction = requireNotNull(choice)
                val action = JSONObject().put("kind", if (exit == null) "place" else "exit").put("instrument", asset.key.instrument)
                    .put("listing", asset.key.listing).put("specification", spec?.specification).put("publication", spec?.publication).put("side", side)
                if (exit != null) action.put("product", instruction.product).put("quantity", q).put("expected_position", exit.quantity.toPlainString())
                else action.put("instruction", instruction.wire()).put("terms", terms(requireNotNull(q), l, t))
                if (trading.submit(action)) close()
            }, enabled = valid, modifier = Modifier.testTag("trade-submit")) { Text("Submit synthetic order") }
        },
        dismissButton = { TextButton(close) { Text("Close") } })
}

@Composable
private fun Choice(label: String, current: String, items: List<String>, change: (String) -> Unit) {
    var open by remember { mutableStateOf(false) }
    Box {
        OutlinedButton({ open = true }, enabled = items.isNotEmpty()) { Text("$label / $current") }
        DropdownMenu(open, { open = false }) {
            items.forEach { key -> DropdownMenuItem(text = { Text(if (label == "Validity") key.uppercase() else label(key)) },
                onClick = { open = false; change(key) }) }
        }
    }
}

@Composable
private fun ExactField(label: String, text: String, set: (String) -> Unit, valid: String?) =
    OutlinedTextField(text, { if (it.length <= 39) set(it) }, modifier = Modifier.fillMaxWidth().testTag("trade-$label"),
        label = { Text(label) }, singleLine = true, isError = text.isNotEmpty() && valid == null)

@Composable
private fun OrderDetails(trading: TradingSession, order: TradeOrder, enabled: Boolean, close: () -> Unit) {
    var timeline by remember(order.id) { mutableStateOf(emptyList<TradeEvent>()) }
    var fills by remember(order.id) { mutableStateOf(emptyList<TradeFill>()) }
    var requested by remember(order.id) { mutableIntStateOf(1) }
    var more by remember(order.id) { mutableStateOf(false) }
    var cancel by remember(order.id) { mutableStateOf(false) }
    var amend by remember(order.id) { mutableStateOf(false) }
    LaunchedEffect(order.id, order.version, requested) {
        val events = ArrayList<TradeEvent>()
        for (page in 0 until requested) {
            val next = readOrNull { trading.events(order.id, events.lastOrNull()?.sequence ?: 0) } ?: break
            events.addAll(next)
            more = next.size == 24
            if (!more) break
        }
        if (events.isNotEmpty()) timeline = events
        if (order.filled.signum() > 0) readOrNull { trading.fills(order) }?.let { fills = it }
    }
    AlertDialog(onDismissRequest = close, title = { Text("Order details") },
        text = { Column(Modifier.heightIn(max = 400.dp).verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(6.dp)) {
            OrderSummary(order)
            order.limit?.let { Text("Limit ${it.toPlainString()}") }
            order.trigger?.let { Text("Trigger ${it.toPlainString()}") }
            Text("Fills", style = MaterialTheme.typography.titleMedium)
            if (fills.isEmpty()) Text(if (order.filled.signum() > 0) "Fill details unavailable" else "No fills")
            fills.forEach { Text("${it.quantity.toPlainString()} at ${it.price.toPlainString()} / ${it.at}") }
            Text("Order history", style = MaterialTheme.typography.titleMedium)
            timeline.forEach { Text("${it.sequence}. ${label(it.kind)} / ${it.recorded}") }
            if (more && requested < 8) TextButton({ requested++ }) { Text("Load more events") }
            if (order.actionable) Row {
                if (order.instruction.validity == "day" && order.instruction.type != "market") TextButton({ amend = true }, enabled = enabled) { Text("Amend") }
                TextButton({ cancel = true }, enabled = enabled) { Text("Cancel order") }
            }
        } },
        confirmButton = { TextButton(close) { Text("Close") } })
    if (cancel) AlertDialog(onDismissRequest = { cancel = false }, title = { Text("Cancel order") },
        text = { Text("Submit a synthetic cancellation for the displayed order version.") },
        confirmButton = { TextButton({
            if (trading.submit(JSONObject().put("kind", "cancel").put("order", order.id).put("expected", order.version))) {
                cancel = false; close()
            }
        }, enabled = enabled && order.actionable) { Text("Submit cancellation") } },
        dismissButton = { TextButton({ cancel = false }) { Text("Back") } })
    if (amend) AmendTicket(trading, order, enabled, { amend = false }) { amend = false; close() }
}

@Composable
private fun AmendTicket(trading: TradingSession, order: TradeOrder, enabled: Boolean, dismiss: () -> Unit, done: () -> Unit) {
    val expected = remember { order.version }
    var quantity by remember { mutableStateOf(order.quantity.toPlainString()) }
    var limit by remember { mutableStateOf(order.limit?.toPlainString().orEmpty()) }
    var trigger by remember { mutableStateOf(order.trigger?.toPlainString().orEmpty()) }
    val q = exact(quantity, order.quantityScale, order.lot.unscaledValue(), false)
    val l = if (order.instruction.limit) exact(limit, order.priceScale, order.tick.unscaledValue(), order.signed) else null
    val t = if (order.instruction.trigger) exact(trigger, order.priceScale, order.tick.unscaledValue(), order.signed) else null
    AlertDialog(onDismissRequest = dismiss, title = { Text("Amend order") },
        text = { Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
            ExactField("Quantity",quantity,{ quantity=it },q)
            if (order.instruction.limit) ExactField("Limit price",limit,{ limit=it },l)
            if (order.instruction.trigger) ExactField("Trigger price",trigger,{ trigger=it },t)
            if (expected != order.version) Text("Order changed. Review the latest version.")
        } },
        confirmButton = { TextButton({
            if (trading.submit(JSONObject().put("kind", "amend").put("order", order.id).put("expected", expected)
                    .put("terms", terms(requireNotNull(q), l, t)))) done()
        }, enabled = enabled && order.actionable && expected == order.version && q != null && q.toBigDecimal() >= order.filled &&
            (!order.instruction.limit || l != null) && (!order.instruction.trigger || t != null)) { Text("Submit amendment") } },
        dismissButton = { TextButton(dismiss) { Text("Back") } })
}

private suspend fun <T> readOrNull(get: suspend () -> T): T? = try { get() }
catch (cancelled: CancellationException) { throw cancelled }
catch (_: Exception) { null }
