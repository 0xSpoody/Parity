import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import parity.gateway.v1.GatewayWire;

public final class Interop {
    private static void require(boolean success) {
        if (!success) {
            throw new IllegalArgumentException("Unexpected gateway fixture");
        }
    }

    public static void main(String[] args) throws Exception {
        var path = Path.of(args[0]);
        var snapshot = GatewayWire.Envelope.parseFrom(Files.readAllBytes(path.resolve("snapshot.bin")));
        require(snapshot.getVersion() == 1 && snapshot.getRevision() == 1 && snapshot.getSequence() == 0);
        require(snapshot.getDictionaryCount() == 1 && snapshot.getCatalogGeneration().size() == 16);
        var row = GatewayWire.Record.parseFrom(snapshot.getRecords(0));
        require(row.getKey() == snapshot.getDictionary(0).getKey());
        require(row.getQuote().hasLast() && row.getQuote().getLast() == 0 && !row.getQuote().hasVolume());

        var correction = GatewayWire.Record.parseFrom(Files.readAllBytes(path.resolve("correction.bin"))).getCorrection();
        var candle = correction.getCandle();
        var volume = candle.getVolume();
        var exact = BigInteger.valueOf(volume.getHigh()).shiftLeft(64)
            .add(new BigInteger(Long.toUnsignedString(volume.getLow())));
        require(exact.equals(BigInteger.ONE.shiftLeft(64).add(BigInteger.valueOf(37))));
        require(candle.hasTrades() && candle.getTrades() == 0 && candle.getObservations() > 0xffffffffL);
        require(candle.getLow() == -50 && candle.getStart().getNanos() == 859 && correction.getRevision() == 2);

        var command = GatewayWire.Command.newBuilder().setVersion(1).setRevision(1)
            .addSelectors(snapshot.getDictionary(0).getSelector()).build();
        Files.write(path.resolve("java-command.bin"), command.toByteArray());
        System.out.println("Generated Java verified exact gateway values and produced a subscription command");
    }
}
