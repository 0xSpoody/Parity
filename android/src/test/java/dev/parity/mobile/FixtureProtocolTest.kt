package dev.parity.mobile

import com.google.protobuf.ByteString
import java.io.File
import java.math.BigInteger
import java.time.Instant
import java.util.UUID
import org.junit.Assert.*
import org.junit.Test
import parity.gateway.v1.GatewayWire as Wire

class FixtureProtocolTest {
    private fun fixture(name: String) = File("../protocol/gateway/$name").readBytes()

    @Test fun rustSnapshotAndCommandPreserveExactPresence() {
        val original = Wire.Envelope.parseFrom(fixture("snapshot.bin"))
        val selector = original.getDictionary(0).selector
        val key = ListingKey(selector.instrument.uuid(), selector.listing.uuid())
        val scope = MarketScope(original.catalogGeneration.uuid(), selector.provider.uuid(), selector.dataset.uuid(), selector.stream)
        val select = Select(key, 1)
        val decoder = MarketDecoder(scope, setOf(select))
        val first = decoder.apply(original.toByteArray())
        val quote = first.rows.getValue(key).quote!!
        assertTrue(first.snapshot)
        assertTrue(quote.hasLast()); assertEquals(0L, quote.last); assertFalse(quote.hasVolume())
        val encoded = Wire.Command.newBuilder().setVersion(1).setRevision(1).addSelectors(select.wire(scope)).build()
        assertEquals(Wire.Command.parseFrom(fixture("java-command.bin")), encoded)
        val update = Wire.Record.newBuilder().setKey(1).setQuote(quote.toBuilder().setLast(-9007199254740993L)).build()
        val makeUpdate = original.toBuilder().setKind(2).clearDictionary().setRecords(0, update.toByteString())
        assertEquals(-9007199254740993L, decoder.apply(makeUpdate.setSequence(1L).build().toByteArray()).rows.getValue(key).quote!!.last)
        assertThrows(IllegalArgumentException::class.java) { decoder.apply(makeUpdate.setSequence(3L).build().toByteArray()) }
        assertThrows(IllegalArgumentException::class.java) { decoder.apply(makeUpdate.setSequence(2L).setConnection(UUID.randomUUID().bytes()).build().toByteArray()) }
        assertTrue(MarketDecoder(scope, setOf(select)).apply(original.toByteArray()).snapshot)
    }

    @Test fun rustCorrectionRetainsWideVolumeAndNanoseconds() {
        val candle = Wire.Record.parseFrom(fixture("correction.bin")).correction.candle
        assertEquals(BigInteger("18446744073709551653"), FinancialText.wide(candle.volume.high, candle.volume.low))
        assertEquals(859, candle.start.instant().nano)
        assertEquals(-50L, candle.low)
        assertTrue(candle.hasTrades()); assertEquals(0L, candle.trades)
    }

    @Test fun preservesExactTextAtTheDisplayBoundary() {
        assertEquals("-9007199.254740993", FinancialText.scaled(-9_007_199_254_740_993L, 9))
        assertEquals("0.000", FinancialText.scaled(0, 3))
        assertEquals("—", FinancialText.scaled(null, 3))
        assertEquals("0.0001", FinancialText.scaled(1, 4))
        assertEquals(BigInteger("18446744073709551615"), FinancialText.wide(0, -1))
        assertEquals(BigInteger.valueOf(-1), FinancialText.wide(-1, -1))
        assertEquals("-2.50%", FinancialText.percent(BigInteger.valueOf(-1), 40))
        assertNull(FinancialText.percent(BigInteger.ZERO, 0))
        assertTrue(FinancialText.time(Instant.parse("2026-11-27T04:31:45.000000859Z"), "Asia/Kolkata").contains("10:01:45"))
    }

    @Test fun twoVenuesRemainTwoWatchlistKeysAndMovePreservesIdentity() {
        val instrument = UUID.randomUUID()
        val first = ListingKey(instrument, UUID.randomUUID())
        val second = ListingKey(instrument, UUID.randomUUID())
        val list = Watchlist("one", "Pair", listOf(first, second))
        assertNotEquals(first.stable, second.stable)
        assertEquals(first, ListingKey.parse(first.stable))
        assertEquals(listOf(second, first), list.move(0, 1).keys)
        assertSame(list, list.move(0, -1))
    }
}
