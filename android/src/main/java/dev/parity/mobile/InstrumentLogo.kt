package dev.parity.mobile

import android.content.Context
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.size
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.ImageBitmap
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.graphics.luminance
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalDensity
import androidx.compose.ui.unit.dp
import coil3.ImageLoader
import coil3.annotation.ExperimentalCoilApi
import coil3.disk.DiskCache
import coil3.fetch.FetchResult
import coil3.memory.MemoryCache
import coil3.network.ConcurrentRequestStrategy
import coil3.network.cachecontrol.CacheControlCacheStrategy
import coil3.network.okhttp.OkHttpNetworkFetcherFactory
import coil3.request.ImageRequest
import coil3.request.SuccessResult
import coil3.toBitmap
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import okhttp3.Dispatcher
import okio.Path.Companion.toOkioPath
import org.json.JSONObject
import java.util.Locale
import java.util.UUID

@Immutable
data class LogoRefs(val default: String?, val light: String?, val dark: String?) {
    internal fun forTheme(darkTheme: Boolean): String? = (if (darkTheme) dark else light) ?: default

    companion object {
        private val digest = Regex("[0-9a-f]{64}")
        internal fun read(value: JSONObject): LogoRefs {
            fun hash(name: String) = value.optString(name).takeIf(digest::matches)
            return LogoRefs(hash("default"), hash("light"), hash("dark"))
        }
    }
}

internal fun logoSize(pixels: Int): Int = when {
    pixels <= 64 -> 64
    pixels <= 128 -> 128
    else -> 256
}

private val wordBreaks = Regex("[^\\p{L}\\p{M}\\p{N}]+")

internal fun logoInitials(name: String): String {
    val words = name.trim().split(wordBreaks).filter(String::isNotEmpty)
    return words.take(2).joinToString("") { String(Character.toChars(it.codePointAt(0))) }.uppercase(Locale.ROOT).ifEmpty { "·" }
}

@OptIn(ExperimentalCoilApi::class)
private class LogoRequests : ConcurrentRequestStrategy {
    private class Entry(val gate: Mutex = Mutex(), var readers: Int = 0)
    private val active = HashMap<String, Entry>()

    override suspend fun apply(key: String, block: suspend () -> FetchResult): FetchResult {
        val entry = synchronized(active) { active.getOrPut(key, ::Entry).also { it.readers++ } }
        return try { entry.gate.withLock { block() } }
        finally { synchronized(active) { if (--entry.readers == 0) active.remove(key) } }
    }
}

internal object LogoImages {
    private val parallel = Semaphore(8)
    private var loader: ImageLoader? = null

    @OptIn(ExperimentalCoilApi::class, kotlin.time.ExperimentalTime::class)
    @Synchronized fun loader(context: Context): ImageLoader = loader ?: run {
        val app = context.applicationContext
        val dispatcher = Dispatcher().apply { maxRequests = 6; maxRequestsPerHost = 6 }
        val client = fixtureClient(app).newBuilder().dispatcher(dispatcher).retryOnConnectionFailure(false).build()
        ImageLoader.Builder(app)
            .memoryCache { MemoryCache.Builder().maxSizeBytes(12L * 1024 * 1024).build() }
            .diskCache { DiskCache.Builder().directory(app.cacheDir.resolve("logos-v1").toOkioPath()).maxSizeBytes(32L * 1024 * 1024).build() }
            .components { add(OkHttpNetworkFetcherFactory(callFactory = { client },
                cacheStrategy = ::CacheControlCacheStrategy, concurrentRequestStrategy = ::LogoRequests)) }
            .build().also { loader = it }
    }

    suspend fun image(context: Context, digest: String, size: Int): SuccessResult? = parallel.withPermit {
        val origin = BuildConfig.IDENTITY_ENDPOINT.ifEmpty { CATALOG_URL.substringBefore("/mobile/") }
        val url = "$origin/assets/logos/$digest/$size.webp"
        val request = ImageRequest.Builder(context.applicationContext).data(url).size(size)
            .memoryCacheKey(url).diskCacheKey(url).build()
        try {
            loader(context).execute(request) as? SuccessResult
        } catch (cancelled: kotlinx.coroutines.CancellationException) {
            throw cancelled
        } catch (_: Exception) {
            null
        }
    }
}

@Composable
internal fun PrefetchLogos(assets: List<Asset>) {
    val context = LocalContext.current
    val dark = LocalParityColors.current.canvas.luminance() < 0.5f
    val size = logoSize(with(LocalDensity.current) { 24.dp.roundToPx() })
    val first = assets.asSequence().take(4).mapNotNull { it.logos?.forTheme(dark) }.distinct().toList()
    LaunchedEffect(first, size) {
        for (digest in first) launch { LogoImages.image(context, digest, size) }
    }
}

@Composable
internal fun BatchLogos(ids: List<UUID>, fetch: suspend (List<UUID>) -> Map<UUID, LogoRefs>): Map<UUID, LogoRefs> {
    val visible = remember(ids) { ids.distinct().take(512) }
    val results = remember { mutableStateMapOf<UUID, LogoRefs>() }
    val checked = remember { HashSet<UUID>() }
    LaunchedEffect(visible) {
        val needed = visible.filterNot(checked::contains)
        if (needed.isNotEmpty()) {
            try {
                if (checked.size + needed.size > 512) { checked.clear(); results.clear() }
                for (batch in needed.chunked(64)) {
                    results.putAll(fetch(batch))
                    checked.addAll(batch)
                }
            } catch (cancelled: kotlinx.coroutines.CancellationException) { throw cancelled }
            catch (_: Exception) { /* The immediate fallback remains visible. */ }
        }
    }
    return results
}

@Composable
internal fun InstrumentLogo(name: String, logos: LogoRefs?, large: Boolean = false) {
    val context = LocalContext.current
    val colors = LocalParityColors.current
    val size = if (large) 32.dp else 24.dp
    val pixels = logoSize(with(LocalDensity.current) { size.roundToPx() })
    val digest = logos?.forTheme(colors.canvas.luminance() < 0.5f)
    var image by remember(digest, pixels) { mutableStateOf<ImageBitmap?>(null) }
    if (digest != null) LaunchedEffect(digest, pixels) {
        image = LogoImages.image(context, digest, pixels)?.image?.toBitmap()?.asImageBitmap()
    }
    Box(Modifier.size(size).background(colors.canvas), contentAlignment = Alignment.Center) {
        val bitmap = image
        if (bitmap == null) Text(remember(name) { logoInitials(name) }, color = colors.quiet,
            style = MaterialTheme.typography.labelSmall, maxLines = 1)
        else Image(bitmap, contentDescription = null, modifier = Modifier.matchParentSize())
    }
}
