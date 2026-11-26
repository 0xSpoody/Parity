import java.nio.file.Files
import java.nio.file.Path
import org.agrona.concurrent.UnsafeBuffer
import parity.eval.proto.Wire
import parity.eval.sbe.BatchDecoder
import parity.eval.sbe.MessageHeaderDecoder

fun main(args: Array<String>) {
    val directory = Path.of(args.single())
    val proto = Wire.Batch.parseFrom(Files.readAllBytes(directory.resolve("rust-proto.bin")))
    val sbe = BatchDecoder().wrapAndApplyHeader(
        UnsafeBuffer(Files.readAllBytes(directory.resolve("rust-sbe.bin"))), 0, MessageHeaderDecoder()
    )
    check(proto.catalog == sbe.catalog() && proto.session == sbe.session())
    check(proto.sequence == sbe.sequence())
    val rows = sbe.records()
    check(proto.recordsCount == rows.count())
    for (i in 0 until rows.count()) {
        check(rows.hasNext())
        val row = rows.next()
        val expected = proto.getRecords(i)
        check(row.instrument().toUInt() == expected.instrument.toUInt())
        check(row.presence().toInt() == expected.presence)
        check(row.timestamp() == expected.timestamp && row.revision() == expected.revision)
        check(row.quantityHigh() == expected.quantityHigh)
        check(row.quantityLow().toULong() == expected.quantityLow.toULong())
        for (price in 0..3) check(row.prices(price) == expected.getPrices(price))
    }
    println("Kotlin/JVM verified exact values and presence across both generated Java codecs")
}
