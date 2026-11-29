package dev.parity.mobile

import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import coil3.decode.DataSource
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assume.assumeTrue
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class LogoIntegrationTest {
    @Test fun versionedLogoReusesDiskAndMemory() = runBlocking {
        val digest = InstrumentationRegistry.getArguments().getString("logoHash")
        assumeTrue(digest?.matches(Regex("[0-9a-f]{64}")) == true)
        requireNotNull(digest)
        val context = InstrumentationRegistry.getInstrumentation().targetContext
        val loader = LogoImages.loader(context)
        val origin = BuildConfig.IDENTITY_ENDPOINT.ifEmpty { CATALOG_URL.substringBefore("/mobile/") }
        val key = "$origin/assets/logos/$digest/64.webp"
        loader.memoryCache?.remove(coil3.memory.MemoryCache.Key(key))
        loader.diskCache?.remove(key)
        val source = List(6) { async { requireNotNull(LogoImages.image(context, digest, 64)).dataSource } }.awaitAll()
        assertEquals(1, source.count { it == DataSource.NETWORK })
        assertTrue(source.all { it in setOf(DataSource.NETWORK, DataSource.DISK, DataSource.MEMORY_CACHE) })
        assertEquals(DataSource.MEMORY_CACHE, LogoImages.image(context, digest, 64)?.dataSource)
        loader.memoryCache?.clear()
        assertEquals(DataSource.DISK, LogoImages.image(context, digest, 64)?.dataSource)
    }
}
