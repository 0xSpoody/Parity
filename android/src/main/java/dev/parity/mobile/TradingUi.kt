package dev.parity.mobile

import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.selection.selectableGroup
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.hapticfeedback.HapticFeedbackType
import androidx.compose.ui.platform.LocalFocusManager
import androidx.compose.ui.platform.LocalConfiguration
import androidx.compose.ui.platform.LocalHapticFeedback
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.collectAsStateWithLifecycle
import java.math.BigDecimal
import java.util.UUID
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.map
import org.json.JSONObject

@Composable
internal fun TradingAccounts(trading: TradingSession, state: TradingState) {
    if (!state.available) {
        StateLabel("Execution disabled in this fixture", modifier = Modifier.padding(vertical = 12.dp))
        return
    }
    LazyRow(Modifier.fillMaxWidth().selectableGroup(), horizontalArrangement = Arrangement.spacedBy(4.dp)) {
        items(listOf(0, 1)) { slot ->
            Segment(if (slot == 0) "Account A" else "Account B", state.slot == slot, { trading.select(slot) },
                Modifier.testTag("trade-account-$slot"))
        }
        if (state.slot != null) item { ActionLabel("Sign out", trading::logout) }
    }
    state.message?.let { StateLabel(it, modifier = Modifier.padding(vertical = 8.dp)) }
}

@Composable
internal fun OrdersScreen(trading: TradingSession) {
    val p = LocalParityColors.current
    val state by trading.values.collectAsStateWithLifecycle()
    var filter by rememberSaveable { mutableStateOf("Open") }
    var chosen by remember(state.slot) { mutableStateOf<UUID?>(null) }
    val selected = state.orders.firstOrNull { it.id == chosen }
    Heading("Orders", "Synthetic execution")
    TradingAccounts(trading, state)
    if (state.slot == null) return
    if (state.canRetry) ActionLabel("Recover original command", trading::recover, enabled = !state.pending, stroke = true)
    LazyRow(Modifier.fillMaxWidth().selectableGroup()) {
        items(listOf("Open", "Completed", "Other", "Commands")) { value ->
            Segment(value, filter == value, { filter = value })
        }
    }
    Rule()
    val orders = remember(filter, state.orders) {
        when(filter) {
            "Completed" -> state.orders.filter { it.status == "filled" }
            "Other" -> state.orders.filter { it.terminal && it.status != "filled" }
            else -> state.orders.filterNot(TradeOrder::terminal)
        }
    }
    val logos = BatchLogos(remember(orders) { orders.map { it.key.instrument } }, trading::logos)
    LazyColumn(contentPadding = PaddingValues(bottom = 16.dp)) {
        if (filter == "Commands") {
            if (state.commands.isEmpty()) item { Notice("No commands", "Submitted commands will appear here.") }
            items(state.commands, key = TradeCommand::key) { command ->
                Column(Modifier.fillMaxWidth().heightIn(min = 64.dp).clickable(role = Role.Button) { chosen = command.order }
                    .padding(vertical = 12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    Text(command.heading, style = MaterialTheme.typography.titleMedium)
                    Text("Accepted ${command.accepted}", color = p.quiet, style = MaterialTheme.typography.bodySmall)
                    command.dispatch?.let { Text("Dispatch attempted $it", color = p.quiet, style = MaterialTheme.typography.bodySmall) }
                    command.disposition?.let { Text(label(it), style = MaterialTheme.typography.labelMedium) }
                }
                Rule()
            }
        } else {
            if (orders.isEmpty()) item { Notice(if (state.online) "No orders" else "Waiting for execution state",
                if (state.online) "This account has no orders in this view." else "Reconnect to load the authorized order list.") }
            items(orders, key = TradeOrder::id, contentType = { "order" }) { order ->
                Column(Modifier.fillMaxWidth().heightIn(min = 64.dp).clickable(role = Role.Button) { chosen = order.id }
                    .testTag("trade-order").padding(vertical = 12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    OrderSummary(order, logos[order.key.instrument])
                }
                Rule()
            }
        }
        if (state.moreOrders) item { ActionLabel("Load more orders", trading::loadMore, stroke = true) }
    }
    if (selected != null && state.slot != null) OrderDetails(trading, selected, state.online && !state.pending) { chosen = null }
}

@Composable
private fun OrderSummary(order: TradeOrder, logos: LogoRefs? = null) {
    val p = LocalParityColors.current
    Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
        InstrumentLogo(order.heading, logos)
        Text("${label(order.side)} ${order.quantity.toPlainString()} / ${label(order.instruction.type)}", style = MaterialTheme.typography.titleMedium)
    }
    val tint = when {
        order.uncertain || order.pending || order.status == "unreported" -> p.caution
        order.status == "rejected" -> p.negative
        order.status == "filled" || order.status == "partial" -> p.positive
        else -> p.quiet
    }
    StateLabel("${order.heading} / ${order.filled.toPlainString()} filled", tint)
    Text("${label(order.instruction.product)} / ${order.instruction.validity.uppercase()}",
        color = p.quiet, style = MaterialTheme.typography.bodySmall)
    if (order.pending) Text("Command pending", color = p.caution, style = MaterialTheme.typography.bodySmall)
    if (order.uncertain) Text("External state uncertain. Reconciliation pending.", color = p.caution, style = MaterialTheme.typography.bodySmall)
}

@Composable
internal fun TradeControls(
    asset: Asset, trading: TradingSession, compact: Boolean, onPortfolio: () -> Unit,
    content: @Composable (List<TradeMarker>) -> Unit,
) {
    val flow = remember(asset.key, trading) {
        trading.values.map { it.copy(orders = it.orders.filter { row -> row.key == asset.key }, commands = emptyList()) }.distinctUntilChanged()
    }
    val state by flow.collectAsStateWithLifecycle(initialValue = TradingState())
    val p = LocalParityColors.current
    var side by remember(asset.key, state.slot) { mutableStateOf<String?>(null) }
    var selected by remember(asset.key, state.slot) { mutableStateOf<UUID?>(null) }
    val active = state.slot != null && state.online
    val orders = state.orders
    var markers by remember(asset.key, state.slot) { mutableStateOf(emptyList<TradeMarker>()) }
    val knownFills = remember(asset.key, state.slot) { HashMap<UUID, Pair<BigDecimal, List<TradeFill>>>() }
    LaunchedEffect(active, orders) {
        if (!active) {
            markers = emptyList()
            knownFills.clear()
            return@LaunchedEffect
        }
        val all = ArrayList<TradeMarker>()
        val visible = orders.take(12)
        knownFills.keys.retainAll(visible.map(TradeOrder::id).toSet())
        for (order in visible) {
            if (!order.terminal) {
                order.limit?.let { all.add(TradeMarker(it,
                    if (order.uncertain) "Uncertain limit" else if (order.pending) "Pending limit" else "Limit",
                    subdued = order.uncertain || order.pending)) }
                order.trigger?.let { all.add(TradeMarker(it,
                    if (order.uncertain) "Uncertain trigger" else "Stop trigger", subdued = true)) }
            }
            if (order.filled.signum() > 0) {
                val cached = knownFills[order.id]
                val fills = if (cached?.first == order.filled) cached.second else {
                    readOrNull { trading.fills(order) }?.takeLast(4)?.also { knownFills[order.id] = order.filled to it }
                }
                fills?.forEach { all.add(TradeMarker(it.price, if (order.side == "buy") "Buy fill" else "Sell fill", it.at)) }
            }
        }
        markers = all
    }
    if (!compact && state.available && asset.key.listing != null) {
        if (state.slot == null) TradingAccounts(trading, state)
        else {
            Row(Modifier.fillMaxWidth().padding(vertical = 8.dp), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                ActionLabel("Buy", { side = "buy" }, Modifier.weight(1f).testTag("trade-buy"), enabled = active && !state.pending,
                    stroke = true, tint = p.positive)
                ActionLabel("Sell", { side = "sell" }, Modifier.weight(1f).testTag("trade-sell"), enabled = active && !state.pending,
                    stroke = true, tint = p.negative)
                ActionLabel("Portfolio", onPortfolio, Modifier.weight(1f))
            }
            state.message?.let { StateLabel(it, p.caution, Modifier.padding(bottom = 8.dp)) }
        }
    }
    content(if (active) markers else emptyList())
    if (!compact && active) {
        val working = remember(orders) { orders.filterNot(TradeOrder::terminal).take(8) }
        if (working.isNotEmpty()) {
            SectionName("Orders on this listing")
            for (order in working) {
                Column(Modifier.fillMaxWidth().heightIn(min = Target).clickable(role = Role.Button) { selected = order.id }
                    .padding(vertical = 8.dp)) { OrderSummary(order, asset.logos) }
                Rule()
            }
        }
        side?.let { OrderTicket(trading, asset, it, null) { side = null } }
        orders.firstOrNull { it.id == selected }?.let { OrderDetails(trading, it, !state.pending) { selected = null } }
    }
}

@Composable
internal fun OrderTicket(trading: TradingSession, asset: Asset, side: String, exit: AccountView.Position?, close: () -> Unit) {
    val p = LocalParityColors.current
    val haptics = LocalHapticFeedback.current
    val focus = LocalFocusManager.current
    val locale = LocalConfiguration.current.locales[0]
    var ticket by remember { mutableStateOf<Ticket?>(null) }
    var balance by remember { mutableStateOf<AccountView.Balance?>(null) }
    var failed by remember { mutableStateOf(false) }
    var advanced by remember { mutableStateOf(false) }
    var review by remember { mutableStateOf(false) }
    var type by remember { mutableStateOf(if (exit != null) "market" else "limit") }
    var product by remember { mutableStateOf(exit?.product) }
    var validity by remember { mutableStateOf(if (exit != null) "ioc" else "day") }
    var quantity by remember { mutableStateOf(entryText(exit?.quantity?.abs()?.toPlainString().orEmpty(), locale)) }
    var limit by remember { mutableStateOf("") }
    var trigger by remember { mutableStateOf("") }
    LaunchedEffect(asset.key) {
        val resolved = readOrNull { trading.ticket(asset.key) }
        ticket = resolved
        failed = resolved == null
        if (resolved != null) balance = readOrNull { trading.account(asset.key) }?.balances?.firstOrNull { it.currency == resolved.currency }
    }
    val spec = ticket
    val choice = spec?.choices?.firstOrNull { it.type == type && it.product == product && it.validity == validity }
    val q = remember(quantity, spec, locale) { spec?.let { exactEntry(quantity, locale, it.quantityScale, it.lot, false, it.max) } }
    val l = remember(limit, spec, type, locale) { spec?.takeIf { type == "limit" || type == "stop_limit" }?.let { exactEntry(limit, locale, it.priceScale, it.tick, it.signed) } }
    val t = remember(trigger, spec, type, locale) { spec?.takeIf { type == "stop_market" || type == "stop_limit" }?.let { exactEntry(trigger, locale, it.priceScale, it.tick, it.signed) } }
    val valid = spec?.enabled == true && choice != null && q != null && (!choice.limit || l != null) &&
        (!choice.trigger || t != null) && (exit == null || q.toBigDecimal() <= exit.quantity.abs())
    val estimate = remember(q, l, asset.multiplier) {
        if (l != null && q != null && asset.multiplier == null) l.toBigDecimal().multiply(q.toBigDecimal()).toPlainString() else null
    }
    val title = if (exit != null) "Exit ${asset.symbol}" else "${label(side)} ${asset.symbol}"
    ParitySheet(if (review) "Review order" else title, close) {
        Column(Modifier.weight(1f, fill = false).verticalScroll(rememberScrollState()).padding(vertical = 12.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)) {
            if (review && choice != null) {
                StateLabel("Synthetic order", p.caution)
                SectionName(title)
                Readout("Order type", label(choice.type))
                Readout("Product / validity", "${label(choice.product)} / ${choice.validity.uppercase()}")
                Readout("Quantity", q, numeric = true)
                if (choice.limit) Readout("Limit price", l, numeric = true)
                if (choice.trigger) Readout("Trigger price", t, numeric = true)
                if (exit != null) Readout("Observed position", exit.quantity.toPlainString(), numeric = true)
                if (estimate != null) Readout("Indicative order value", "$estimate ${asset.currency.orEmpty()}", numeric = true)
                Readout("Reported available margin", balance?.margin, numeric = true)
                Readout("Reported margin requirement", balance?.requirement, numeric = true)
                Text("Submission records a local command. Broker acknowledgement follows separately.", color = p.quiet)
            } else when {
                failed -> Notice("Execution unavailable", "The account, listing or session does not allow this ticket.")
                spec == null -> Text("Reading execution terms…")
                else -> {
                    if (exit == null) {
                        TicketChoice("Order type", label(type), spec.choices.map(Instruction::type).distinct()) {
                            type = it
                            product = null
                            validity = "day"
                        }
                        TicketChoice("Product", product?.let(::label) ?: "Select",
                            spec.choices.filter { it.type == type }.map(Instruction::product).distinct()) { product = it }
                    } else StateLabel("Market IOC / ${label(exit.product)} / observed ${exit.quantity.toPlainString()}", p.caution)
                    ExactField("Quantity", quantity, { quantity = it }, q)
                    if (type == "limit" || type == "stop_limit") ExactField("Limit price", limit, { limit = it }, l)
                    if (type == "stop_market" || type == "stop_limit") ExactField("Trigger price", trigger, { trigger = it }, t)
                    Readout("Lot / tick", "${BigDecimal(spec.lot,spec.quantityScale)} / ${BigDecimal(spec.tick,spec.priceScale)}", numeric = true)
                    if (exit == null) ActionLabel(if (advanced) "Hide advanced" else "Advanced · ${validity.uppercase()}",
                        { advanced = !advanced }, Modifier.fillMaxWidth(), stroke = true)
                    if (exit == null && advanced) TicketChoice("Validity", validity.uppercase(),
                        spec.choices.filter { it.type == type && it.product == product }.map(Instruction::validity).distinct()) { validity = it }
                    if (advanced) {
                        Readout("Quote currency", asset.currency ?: spec.currency.toString())
                        Readout("Catalog publication", spec.publication.toString(), numeric = true)
                        if (asset.multiplier != null) Readout("Multiplier", asset.multiplier, numeric = true)
                        if (asset.expiry != null) Readout("Expiry", asset.expiry)
                        Readout("Reported available margin", balance?.margin, numeric = true)
                    }
                    if (!spec.enabled) StateLabel("Order placement disabled", p.caution)
                    if (choice == null && product != null) StateLabel("This combination is unavailable", p.caution)
                }
            }
        }
        if (review) {
            Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                ActionLabel("Edit", { review = false }, Modifier.weight(.3f), stroke = true)
                ActionLabel("Submit synthetic order", {
                    val instruction = requireNotNull(choice)
                    val action = JSONObject().put("kind", if (exit == null) "place" else "exit").put("instrument", asset.key.instrument)
                        .put("listing", asset.key.listing).put("specification", spec?.specification).put("publication", spec?.publication).put("side", side)
                    if (exit != null) action.put("product", instruction.product).put("quantity", q).put("expected_position", exit.quantity.toPlainString())
                    else action.put("instruction", instruction.wire()).put("terms", terms(requireNotNull(q), l, t))
                    if (trading.submit(action)) close()
                }, Modifier.weight(.7f).testTag("trade-submit"), enabled = valid, solid = true)
            }
        } else ActionLabel("Review order", {
            focus.clearFocus()
            haptics.performHapticFeedback(HapticFeedbackType.TextHandleMove)
            review = true
        }, Modifier.fillMaxWidth(), enabled = valid, solid = true)
    }
}

@Composable
private fun TicketChoice(title: String, current: String, items: List<String>, change: (String) -> Unit) {
    var expanded by remember { mutableStateOf(false) }
    Box {
        ActionLabel("$title / $current", { expanded = true }, Modifier.fillMaxWidth(), enabled = items.isNotEmpty(), stroke = true)
        DropdownMenu(expanded, { expanded = false }, containerColor = LocalParityColors.current.elevated, shape = Corner) {
            items.forEach { key -> DropdownMenuItem(text = { Text(if (title == "Validity") key.uppercase() else label(key)) },
                onClick = { expanded = false; change(key) }) }
        }
    }
}

@Composable
private fun ExactField(label: String, text: String, set: (String) -> Unit, valid: String?) =
    OutlinedTextField(text, { if (it.length <= 39) set(it) }, modifier = Modifier.fillMaxWidth().testTag("trade-$label"),
        label = { Text(label) }, singleLine = true, isError = text.isNotEmpty() && valid == null,
        textStyle = Financial, keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Ascii), shape = Corner,
        supportingText = if (text.isNotEmpty() && valid == null) ({ Text("Check the permitted increment and range.") }) else null)

@Composable
private fun OrderDetails(trading: TradingSession, order: TradeOrder, enabled: Boolean, close: () -> Unit) {
    val p = LocalParityColors.current
    var timeline by remember(order.id) { mutableStateOf(emptyList<TradeEvent>()) }
    var fills by remember(order.id) { mutableStateOf(emptyList<TradeFill>()) }
    var requested by remember(order.id) { mutableIntStateOf(1) }
    var more by remember(order.id) { mutableStateOf(false) }
    var cancelVersion by remember(order.id) { mutableStateOf<Long?>(null) }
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
    when {
        amend -> AmendTicket(trading, order, enabled, { amend = false }) { amend = false; close() }
        cancelVersion != null -> ParitySheet("Cancel order", { cancelVersion = null }) {
            val expected = cancelVersion
            Text("Submit a synthetic cancellation for the reviewed order version.", Modifier.padding(vertical = 16.dp))
            if (expected != order.version) StateLabel("Order changed. Review the latest version.", p.caution)
            ActionLabel("Submit cancellation", {
                if (trading.submit(JSONObject().put("kind", "cancel").put("order", order.id).put("expected", expected))) close()
            }, Modifier.fillMaxWidth(), enabled = enabled && order.actionable && expected == order.version, solid = true)
            ActionLabel("Back", { cancelVersion = null })
        }
        else -> ParitySheet("Order details", close) {
            Column(Modifier.weight(1f, fill = false).verticalScroll(rememberScrollState()).padding(vertical = 12.dp),
                verticalArrangement = Arrangement.spacedBy(6.dp)) {
                OrderSummary(order)
                order.limit?.let { Readout("Limit", it.toPlainString(), numeric = true) }
                order.trigger?.let { Readout("Trigger", it.toPlainString(), numeric = true) }
                SectionName("Fills")
                if (fills.isEmpty()) Text(if (order.filled.signum() > 0) "Fill details unavailable" else "No fills", color = p.quiet)
                fills.forEach {
                    Text("${it.quantity.toPlainString()} at ${it.price.toPlainString()}", style = Financial)
                    Text(it.at.toString(), color = p.quiet, style = MaterialTheme.typography.bodySmall)
                    Rule()
                }
                SectionName("Order history")
                timeline.forEach {
                    Text("${it.sequence}. ${label(it.kind)}", style = MaterialTheme.typography.titleSmall)
                    Text(it.recorded.toString(), color = p.quiet, style = MaterialTheme.typography.bodySmall)
                }
                if (more && requested < 8) ActionLabel("Load more events", { requested++ }, stroke = true)
            }
            if (order.actionable) Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                if (order.instruction.validity == "day" && order.instruction.type != "market")
                    ActionLabel("Amend", { amend = true }, Modifier.weight(1f), enabled = enabled, stroke = true)
                ActionLabel("Cancel order", { cancelVersion = order.version }, Modifier.weight(1f), enabled = enabled, stroke = true)
            }
        }
    }
}

@Composable
private fun AmendTicket(trading: TradingSession, order: TradeOrder, enabled: Boolean, dismiss: () -> Unit, done: () -> Unit) {
    val locale = LocalConfiguration.current.locales[0]
    val expected = remember { order.version }
    var quantity by remember { mutableStateOf(entryText(order.quantity.toPlainString(), locale)) }
    var limit by remember { mutableStateOf(entryText(order.limit?.toPlainString().orEmpty(), locale)) }
    var trigger by remember { mutableStateOf(entryText(order.trigger?.toPlainString().orEmpty(), locale)) }
    val q = exactEntry(quantity, locale, order.quantityScale, order.lot.unscaledValue(), false)
    val l = if (order.instruction.limit) exactEntry(limit, locale, order.priceScale, order.tick.unscaledValue(), order.signed) else null
    val t = if (order.instruction.trigger) exactEntry(trigger, locale, order.priceScale, order.tick.unscaledValue(), order.signed) else null
    ParitySheet("Amend order", dismiss) {
        Column(Modifier.weight(1f, fill = false).verticalScroll(rememberScrollState()).padding(vertical = 12.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)) {
            ExactField("Quantity", quantity, { quantity = it }, q)
            if (order.instruction.limit) ExactField("Limit price", limit, { limit = it }, l)
            if (order.instruction.trigger) ExactField("Trigger price", trigger, { trigger = it }, t)
            if (expected != order.version) StateLabel("Order changed. Review the latest version.", LocalParityColors.current.caution)
        }
        ActionLabel("Submit amendment", {
            if (trading.submit(JSONObject().put("kind", "amend").put("order", order.id).put("expected", expected)
                    .put("terms", terms(requireNotNull(q), l, t)))) done()
        }, Modifier.fillMaxWidth(), enabled = enabled && order.actionable && expected == order.version && q != null &&
            q.toBigDecimal() > order.filled && (!order.instruction.limit || l != null) && (!order.instruction.trigger || t != null), solid = true)
        ActionLabel("Back", dismiss)
    }
}

private suspend fun <T> readOrNull(get: suspend () -> T): T? = try { get() }
catch (cancelled: CancellationException) { throw cancelled }
catch (_: Exception) { null }
