package xenny.green;

import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.GlobalKTable;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import xenny.Checked;
import xenny.Pipeline;
import xenny.RecordReader;
import xenny.SerdeFactory;

/** NYC green taxi trips: TLC Parquet files, checked against the rules below and joined to zone names. */
public final class GreenPipeline implements Pipeline<Trip, CleanTrip> {

    private static final Logger log = LoggerFactory.getLogger(GreenPipeline.class);

    // Its own copy of the zone lookup: pipelines share no topics.
    static final String ZONES = "ref.zones.green";

    // Rule limits; see section 11 of sql/explore.sql.
    static final Duration MAX_DURATION = Duration.ofDays(1);
    static final double MAX_MILES = 100;

    /** A trip with its pickup zone looked up; a null zone means the ID isn't in the zone lookup. */
    private record Zoned(Trip trip, Zone pickup) {}

    @Override
    public String name() {
        return "green";
    }

    @Override
    public RecordReader<Trip> open(Path file, String sourceFile, Instant ingestedAt)
            throws RecordReader.BadFileException {
        return new TripReader(file, sourceFile, ingestedAt);
    }

    /** Publishes the zone lookup CSV to the zones topic, keyed by location ID. Rerunning rewrites the same keys. */
    @Override
    public void prepare(String bootstrap, Map<String, Object> registry) throws Exception {
        String url = System.getenv("ZONES_URL");
        HttpResponse<String> response = HttpClient.newHttpClient()
            .send(HttpRequest.newBuilder(URI.create(url)).build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET " + url + " returned " + response.statusCode());
        }
        // Rows look like: 1,"EWR","Newark Airport","EWR". No field contains a comma.
        List<String> rows = response.body().lines().skip(1).filter(line -> !line.isBlank()).toList();

        Map<String, Object> config = new HashMap<>(registry);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroKafkaSerializer.class);
        try (var producer = new KafkaProducer<String, Zone>(config)) {
            for (String row : rows) {
                String[] f = row.strip().replace("\"", "").split(",");
                var zone = new Zone(Integer.parseInt(f[0]), f[1], f[2], f[3]);
                producer.send(new ProducerRecord<>(ZONES, f[0], zone)).get();
            }
        }
        log.info("Loaded {} zones into {}", rows.size(), ZONES);
    }

    @Override
    public KStream<String, Checked<Trip, CleanTrip>> check(
            StreamsBuilder builder, KStream<String, Trip> raw, SerdeFactory serdes) {
        GlobalKTable<String, Zone> zones = builder.globalTable(
            ZONES, Consumed.with(Serdes.String(), serdes.of(Zone.class)), Materialized.as("zones"));
        return raw
            .leftJoin(zones, (key, trip) -> zoneKey(trip.getPickupLocationId()), Zoned::new)
            .leftJoin(zones, (key, z) -> zoneKey(z.trip().getDropoffLocationId()), (z, dropoff) -> {
                String rule = failedRule(z.trip(), z.pickup(), dropoff);
                return rule != null
                    ? Checked.<Trip, CleanTrip>reject(z.trip(), rule)
                    : Checked.pass(z.trip(), toClean(z.trip(), z.pickup(), dropoff));
            });
    }

    /** The first rule the trip fails, or null if it passes them all. */
    static String failedRule(Trip t, Zone pickup, Zone dropoff) {
        // Refunds and voids: a negative copy of an earlier trip.
        if (negative(t.getFareAmount()) || negative(t.getTotalAmount())) {
            return "reversal";
        }
        Instant start = t.getPickupTime();
        Instant end = t.getDropoffTime();
        if (start == null || end == null || end.isBefore(start)
                || Duration.between(start, end).compareTo(MAX_DURATION) > 0) {
            return "bad_duration";
        }
        // Zero is allowed: flat-rate and flex-fare trips often don't record distance.
        Double miles = t.getTripDistance();
        if (miles != null && (miles < 0 || miles > MAX_MILES)) {
            return "bad_distance";
        }
        if (pickup == null || dropoff == null) {
            return "unknown_zone";
        }
        return null;
    }

    private static boolean negative(Double amount) {
        return amount != null && amount < 0;
    }

    private static String zoneKey(Integer locationId) {
        return locationId == null ? null : locationId.toString();
    }

    /** Copies the fields both schemas share, by name, then adds the zone names. */
    static CleanTrip toClean(Trip trip, Zone pickup, Zone dropoff) {
        var clean = new CleanTrip();
        for (Schema.Field f : Trip.getClassSchema().getFields()) {
            clean.put(f.name(), trip.get(f.pos()));
        }
        clean.setPickupBorough(pickup.getBorough());
        clean.setPickupZone(pickup.getZone());
        clean.setDropoffBorough(dropoff.getBorough());
        clean.setDropoffZone(dropoff.getZone());
        return clean;
    }
}
