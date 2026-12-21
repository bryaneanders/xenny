package xenny.green;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import xenny.RecordReader;

class TripReaderTest {

    // Three real rows from green_tripdata_2026-07.parquet; the third has nulls.
    private static final Path SAMPLE = Path.of("src/test/resources/green-sample.parquet");
    private static final Instant INGESTED_AT = Instant.parse("2026-10-25T00:00:00Z");

    @Test
    void mapsRowsAndConvertsNewYorkTimesToUtc() throws Exception {
        try (var reader = new TripReader(SAMPLE, "green/sample.parquet", INGESTED_AT)) {
            Trip first = reader.next();
            assertEquals("green/sample.parquet", first.getSourceFile().toString());
            assertEquals(1, first.getRowNumber());
            assertEquals(INGESTED_AT, first.getIngestedAt());
            assertEquals(2, first.getVendorId());
            // 00:00:00 EDT is 04:00:00 UTC.
            assertEquals(Instant.parse("2026-07-01T04:00:00Z"), first.getPickupTime());
            assertEquals(1L, first.getPassengerCount());
            assertEquals(130, first.getPickupLocationId());
            assertEquals(80.0, first.getFareAmount());
            assertEquals(1L, first.getTripType());
            assertNull(first.getEhailFee());

            assertEquals(2, reader.next().getRowNumber());

            Trip third = reader.next();
            assertEquals(3, third.getRowNumber());
            assertNull(third.getPassengerCount());
            assertNull(third.getTripType());
            assertEquals("A", third.getRequestSource().toString());

            assertNull(reader.next());
        }
    }

    @Test
    void rejectsFilesThatArentParquet(@TempDir Path dir) throws Exception {
        Path notParquet = Files.writeString(dir.resolve("bad.parquet"), "not a parquet file");
        assertThrows(RecordReader.BadFileException.class, () -> {
            try (var reader = new TripReader(notParquet, "green/bad.parquet", INGESTED_AT)) {
                reader.next();
            }
        });
    }
}
