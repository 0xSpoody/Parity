package dev.parity.mobile

import java.math.BigInteger
import java.time.Instant
import java.time.LocalDate
import java.util.TreeMap
import java.util.UUID
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.json.JSONObject
import parity.gateway.v1.GatewayWire as Wire

internal data class ChartTimeframe(val code: Int, val label: String, val seconds: Long) {
    companion object {
        val candidates = listOf(ChartTimeframe(5,"1m",60),ChartTimeframe(7,"5m",300),ChartTimeframe(8,"15m",900),
            ChartTimeframe(10,"1h",3600),ChartTimeframe(13,"1D",86400),ChartTimeframe(14,"1W",604800),ChartTimeframe(15,"1M",2592000))
        val initial = candidates.first()
    }
}

internal data class ChartIdentity(
    val generation: UUID, val selector: Select, val provider: UUID, val dataset: UUID, val stream: Int,
    val specification: UUID, val calendar: UUID, val calendarRevision: Int, val method: Int, val sessionKind: Int,
    val priceScale: Int, val quantityScale: Int,
)

/** Coefficients and times are exact. Only the drawing and indicator layers use screen coordinates. */
internal data class ChartBar(
    val from: Instant, val until: Instant, val session: Int?, val tradingDate: LocalDate,
    val open: Long, val high: Long, val low: Long, val close: Long, val volume: BigInteger?,
    val volumeComplete: Boolean, val phase: Int, val quality: Int, val clipped: Boolean, val calendarComplete: Boolean,
    val timeQuality: Int = 1,
) {
    init { require(from < until && high >= maxOf(open, close) && low <= minOf(open, close) && volume?.signum() != -1) }
}

internal data class ChartEdition(val from: Instant, val revision: ULong, val edition: Long?, val bar: ChartBar?) {
    init { require(revision > 0uL && edition?.let { it > 0 } != false && (bar == null || bar.from == from)) }
}
internal data class ChartGap(val from: Instant, val until: Instant, val reason: String)
internal data class ChartChange(val identity: ChartIdentity, val edition: ChartEdition? = null, val gap: ChartGap? = null, val reset: Boolean = false)
internal data class ChartPage(val identity: ChartIdentity,val rows: List<ChartEdition>,val next: String?,val gaps: List<ChartGap>,val timezone: String,val frames: Set<Int>)

private fun JSONObject.present(key: String) = !isNull(key)

private fun JSONObject.point(start: Instant): ChartBar {
    val quality=getJSONObject("quality")
    return ChartBar(start,Instant.parse(getString("end")),if (present("session")) getInt("session") else null,
        LocalDate.parse(getString("trading_date")),getString("open").toLong(),getString("high").toLong(),getString("low").toLong(),
        getString("close").toLong(),if(present("volume")) getString("volume").toBigInteger() else null,
        getBoolean("volume_complete"),when(getString("phase")){"Active"->1;"Provisional"->2;"Final"->3;else->error("unknown phase")},
        (if(quality.getBoolean("complete")) 1 else 0) or (if(quality.getBoolean("corrected")) 2 else 0) or (if(quality.getBoolean("unresolved")) 4 else 0),
        getBoolean("clipped"),getBoolean("calendar_complete"),
        when(quality.getString("time")){"Exchange"->1;"Provider"->2;"Reception"->3;else->error("unknown time quality")})
}

internal suspend fun FixtureApi.chart(key: ListingKey, frame: ChartTimeframe, cursor: String?): ChartPage = withContext(Dispatchers.Default) {
    val body=get("charts/${key.instrument}",mapOf("listing" to requireNotNull(key.listing).toString(),"frame" to frame.code.toString(),"cursor" to cursor),262_144)
    val series=body.getJSONObject("series")
    require(series.getString("instrument") == key.instrument.toString() && series.getString("listing") == key.listing.toString())
    val source=series.getJSONObject("source")
    require(series.getString("method") == "Trades" && series.getString("session_kind") == "Regular")
    val id=ChartIdentity(UUID.fromString(body.getString("generation")), Select(key,4,frame.code),
        UUID.fromString(source.getString("provider")),UUID.fromString(source.getString("dataset")),source.getInt("stream"),
        UUID.fromString(series.getString("specification")),UUID.fromString(series.getString("calendar")),series.getInt("calendar_revision"),1,1,
        series.getInt("price_scale"),series.getInt("quantity_scale"))
    require(id.priceScale in 0..18 && id.quantityScale in 0..18)
    val rows=body.getJSONArray("rows")
    require(rows.length()<=160)
    val gaps=body.getJSONArray("gaps")
    require(gaps.length()<=24)
    val frames=body.getJSONArray("frames")
    require(frames.length()<=15)
    ChartPage(id,List(rows.length()){ i->
        val row=rows.getJSONObject(i)
        val at=Instant.parse(row.getString("start"))
        ChartEdition(at,row.getString("revision").toULong(),row.getString("edition").toLong(),row.optJSONObject("candle")?.point(at))
    },if(body.present("cursor")) body.getString("cursor") else null,List(gaps.length()){i->
        val gap=gaps.getJSONObject(i)
        ChartGap(Instant.parse(gap.getString("from")),Instant.parse(gap.getString("until")),gap.getString("kind"))
    },body.getString("timezone"),List(frames.length()){frames.getInt(it)}.toSet())
}

internal fun Wire.Record.chartChange(generation:UUID, selector:Select, definition:Wire.Dictionary):ChartChange {
    val meta=definition.series
    val source=definition.selector
    val id=ChartIdentity(generation,selector,source.provider.uuid(),source.dataset.uuid(),source.stream,
        meta.specification.uuid(),meta.calendar.uuid(),meta.calendarRevision,meta.method,meta.sessionKind,definition.priceScale,definition.quantityScale)
    fun Wire.Candlestick.point(): ChartBar {
        require(hasStart() && hasEnd() && phase in 1..3)
        return ChartBar(start.instant(),end.instant(),session.takeIf { hasSession() },LocalDate.ofEpochDay(tradingDay.toLong()-719163),
            open,high,low,close,volume.takeIf{hasVolume()}?.let{FinancialText.wide(it.high,it.low)},volumeComplete,phase,
            (quality shr 2) and 7,clipped,calendarComplete,quality and 3)
    }
    val candle=when(dataCase) {
        Wire.Record.DataCase.ACTIVE -> active
        Wire.Record.DataCase.COMPLETED -> completed
        Wire.Record.DataCase.CORRECTION -> {
            val rev=correction
            return ChartChange(id,ChartEdition(rev.start.instant(),rev.revision.toULong(),null,rev.candle.takeIf{rev.hasCandle()}?.point()))
        }
        Wire.Record.DataCase.STATUS -> return ChartChange(id,gap=if(status.hasFrom()&&status.hasUntil())
            ChartGap(status.from.instant(),status.until.instant(),"Live gap") else null, reset=status.code!=1)
        else->error("unexpected chart record")
    }
    return ChartChange(id,ChartEdition(candle.start.instant(),candle.revision.toULong(),null,candle.point()))
}

/** A page-sized archive plus a bounded, independent overlay from this generation. */
internal class ChartArchive {
    private val history=TreeMap<Instant,ChartEdition>()
    private val live=TreeMap<Instant,ChartEdition>()
    var archive=emptyList<ChartBar>(); private set
    fun page(items:List<ChartEdition>) {
        for(item in items) {
            val old=history[item.from]
            if(old==null || requireNotNull(item.edition)>requireNotNull(old.edition)) history[item.from]=item
            val pending=live[item.from]
            if(pending!=null && pending.revision<=history.getValue(item.from).revision) live.remove(item.from)
        }
        while(history.size>640) history.pollFirstEntry()
        archive=history.values.mapNotNull{it.bar}
    }
    fun update(item:ChartEdition) {
        val prior=live[item.from]
        val committed=history[item.from]
        if ((prior==null || item.revision>=prior.revision) && (committed==null || item.revision>committed.revision)) live[item.from]=item
        while(live.size>64) live.pollFirstEntry()
    }
    fun overlay()=live.values.toList()
    fun resetLive(){live.clear()}
}

internal data class ChartState(
    val frame:ChartTimeframe=ChartTimeframe.initial,val identity:ChartIdentity?=null,val history:List<ChartBar> = emptyList(),
    val overlay:List<ChartEdition> = emptyList(),val gaps:List<ChartGap> = emptyList(),val timezone:String="Etc/UTC",
    val frames:Set<Int> = emptySet(),val more:Boolean=false,val loading:Boolean=false,val stale:Boolean=true,val error:String?=null,
)

internal class ChartSession(private val api:FixtureApi?,private val scope:CoroutineScope) {
    private val state=MutableStateFlow(ChartState())
    val values=state.asStateFlow()
    private var archive=ChartArchive()
    private var key:ListingKey?=null
    private var cursor:String?=null
    private var job:Job?=null
    private var requestGeneration=0L
    private var refreshRequested=false
    private var archiveUpdates=0
    private val buffered=ArrayList<ChartChange>(64)

    fun open(key:ListingKey?,frame:ChartTimeframe=ChartTimeframe.initial) {
        if(this.key==key && state.value.frame==frame) return
        requestGeneration++
        job?.cancel(); job=null
        refreshRequested=false
        archiveUpdates=0
        this.key=key; cursor=null; archive=ChartArchive(); buffered.clear()
        state.value=ChartState(frame=frame)
        if(key?.listing!=null) read(false)
    }
    fun select(frame:ChartTimeframe){open(key,frame)}
    fun refresh(){read(false)}
    fun older(){if(cursor!=null)read(true)}
    fun close(){open(null)}
    fun stale(){state.value=state.value.copy(stale=true)}

    fun pause() {
        requestGeneration++
        refreshRequested=false
        job?.cancel()
        job=null
        state.value=state.value.copy(stale=true,loading=false)
    }

    fun snapshot(selectors:Set<Select>, changes:List<ChartChange>) {
        if(state.value.identity?.selector !in selectors)return
        archive.resetLive(); buffered.clear()
        state.value=state.value.copy(stale=false,overlay=emptyList())
        if(state.value.identity!=null) read(false)
        accept(changes)
    }

    fun accept(changes:List<ChartChange>){
        for(change in changes) {
            if(change.identity.selector.key!=key||change.identity.selector.timeframe!=state.value.frame.code)continue
            if(state.value.identity==null) {
                if(buffered.size==64) {buffered.clear();refreshRequested=true}
                buffered.add(change)
                continue
            }
            if(change.identity!=state.value.identity) {stale();read(false);continue}
            if(change.reset)stale()
            change.edition?.let {
                archive.update(it)
                if (it.bar?.phase != 1) archiveUpdates++
            }
            if(change.gap!=null) state.value=state.value.copy(gaps=(state.value.gaps+change.gap).distinct().takeLast(24),stale=true)
        }
        if(changes.isNotEmpty())state.value=state.value.copy(overlay=archive.overlay())
        if (archiveUpdates >= 20) {
            archiveUpdates=0
            read(false)
        }
    }

    private fun read(older:Boolean){
        val requested=key?:return
        val client=api?:return
        if(job?.isActive==true) {if(!older)refreshRequested=true;return}
        val frame=state.value.frame
        val generation=requestGeneration
        val next=if(older)cursor else null
        job=scope.launch {
            state.value=state.value.copy(loading=true,error=null)
            try {
                var page:ChartPage?=null
                for(attempt in 0..2){
                    try {page=client.chart(requested,frame,next);break}
                    catch(failure:FixtureError){if(failure.code!=503 || attempt==2)throw failure;delay(160L*(attempt+1))}
                }
                val result=requireNotNull(page)
                if(generation!=requestGeneration)return@launch
                if(result.identity!=state.value.identity) {archive=ChartArchive(); cursor=null}
                archive.page(result.rows)
                if(older||cursor==null)cursor=result.next
                val previous=state.value
                state.value=previous.copy(identity=result.identity,history=archive.archive,overlay=archive.overlay(),
                    gaps=if(older)previous.gaps else result.gaps,timezone=result.timezone,frames=result.frames,
                    more=cursor!=null&&archive.archive.size<640,loading=false)
                if(buffered.isNotEmpty()){val pending=buffered.toList();buffered.clear();accept(pending)}
            } catch(cancelled:CancellationException){throw cancelled}
            catch(failure:Exception){
                val kind=(failure as? FixtureError)?.kind
                if(kind=="history_denied"){archive=ChartArchive();cursor=null;state.value=ChartState(frame=frame)}
                if(kind=="history_cursor" && next!=null){cursor=null;refreshRequested=true}
                state.value=state.value.copy(loading=false,stale=true,error=when(kind){"history_denied"->"Historical access ended";"chart_unavailable"->"History unavailable for this listing";else->"History temporarily unavailable"})
            } finally {
                if(generation==requestGeneration){job=null;if(refreshRequested){refreshRequested=false;read(false)}}
            }
        }
    }
}
