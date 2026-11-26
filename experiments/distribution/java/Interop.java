import java.nio.file.Files;
import java.nio.file.Path;

import org.agrona.concurrent.UnsafeBuffer;
import parity.eval.proto.Wire;
import parity.eval.sbe.BatchDecoder;
import parity.eval.sbe.BatchEncoder;
import parity.eval.sbe.MessageHeaderDecoder;
import parity.eval.sbe.MessageHeaderEncoder;

public final class Interop {
    private static void check(boolean valid) {
        if (!valid) {
            throw new IllegalArgumentException("Unexpected fixture data");
        }
    }

    private static void protobuf(Path directory) throws Exception {
        var batch = Wire.Batch.parseFrom(Files.readAllBytes(directory.resolve("rust-proto.bin")));
        check(batch.getVersion() == 1 && batch.getCatalog() == 801 && batch.getSession() == 121);
        check(batch.getSequence() == 987 && batch.getRecordsCount() == 13);
        var result = batch.toBuilder().clearRecords();
        for (int i = 0; i < batch.getRecordsCount(); i++) {
            var row = batch.getRecords(i);
            check(row.getKind() == i + 1 && row.getInstrument() == i + 1 && row.getPricesCount() == 4);
            if (i == 0) check(row.getPresence() == 1 && row.getPrices(0) == 0);
            if (i == 1) check(row.getPrices(1) == -901);
            if (i == 4) check(row.getQuantityHigh() == 1 && row.getQuantityLow() == 37 && row.getRevision() == 6);
            result.addRecords(row.toBuilder());
        }
        Files.write(directory.resolve("java-proto.bin"), result.build().toByteArray());
    }

    private static void sbe(Path directory) throws Exception {
        byte[] input = Files.readAllBytes(directory.resolve("rust-sbe.bin"));
        var inputBuffer = new UnsafeBuffer(input);
        var decoder = new BatchDecoder().wrapAndApplyHeader(inputBuffer, 0, new MessageHeaderDecoder());
        check(decoder.catalog() == 801 && decoder.session() == 121 && decoder.sequence() == 987);
        byte[] output = new byte[input.length];
        var outputBuffer = new UnsafeBuffer(output);
        var encoder = new BatchEncoder().wrapAndApplyHeader(outputBuffer, 0, new MessageHeaderEncoder())
            .catalog(decoder.catalog()).session(decoder.session()).sequence(decoder.sequence());
        var rows = decoder.records();
        check(rows.count() == 13);
        var dest = encoder.recordsCount(rows.count());
        int i = 0;
        for (var source : rows) {
            check(source.kind() == ++i && source.instrument() == i);
            if (i == 1) check(source.presence() == 1 && source.prices(0) == 0);
            if (i == 2) check(source.prices(1) == -901);
            if (i == 5) check(source.quantityHigh() == 1 && source.quantityLow() == 37 && source.revision() == 6);
            dest.next()
                .kind(source.kind())
                .priceScale(source.priceScale())
                .quantityScale(source.quantityScale())
                .presence(source.presence())
                .quality(source.quality())
                .period(source.period())
                .instrument(source.instrument())
                .timestamp(source.timestamp())
                .revision(source.revision())
                .prices(0, source.prices(0))
                .prices(1, source.prices(1))
                .prices(2, source.prices(2))
                .prices(3, source.prices(3))
                .quantityHigh(source.quantityHigh())
                .quantityLow(source.quantityLow())
                .evidenceHigh(source.evidenceHigh())
                .evidenceLow(source.evidenceLow())
                .extent(source.extent())
                .observations(source.observations())
                .trades(source.trades());
        }
        check(encoder.encodedLength() + MessageHeaderEncoder.ENCODED_LENGTH == output.length);
        Files.write(directory.resolve("java-sbe.bin"), output);
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        protobuf(directory);
        sbe(directory);
        System.out.println("Rust -> generated Java Protobuf and FIX SBE: verified 13 record types each");
    }
}

