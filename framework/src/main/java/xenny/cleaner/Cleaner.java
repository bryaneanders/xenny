package xenny.cleaner;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import xenny.Checked;
import xenny.Pipeline;
import xenny.SerdeFactory;

/**
 * raw.NAME -> drop duplicates -> the pipeline's checks. Valid records go to clean.NAME;
 * rejects go to dlq.NAME unchanged, with a "rule" header naming the rule they failed.
 */
public final class Cleaner {

    // Restart duplicates arrive minutes after the original, so a day is plenty.
    static final Duration DEDUPE_WINDOW = Duration.ofDays(1);
    static final String SEEN_STORE = "seen-keys";

    public static String raw(String pipeline) {
        return "raw." + pipeline;
    }

    public static String clean(String pipeline) {
        return "clean." + pipeline;
    }

    public static String dlq(String pipeline) {
        return "dlq." + pipeline;
    }

    /** The raw serde also writes the DLQ, so it must use the raw topic's schema there. */
    public static <R extends SpecificRecord, C extends SpecificRecord> Topology build(
            Pipeline<R, C> pipeline, Serde<R> raw, Serde<C> clean, SerdeFactory serdes, MeterRegistry metrics) {
        String name = pipeline.name();
        var builder = new StreamsBuilder();
        builder.addStateStore(Stores.windowStoreBuilder(
            Stores.persistentWindowStore(SEEN_STORE, DEDUPE_WINDOW, DEDUPE_WINDOW, false),
            Serdes.String(), Serdes.Long()));

        Counter cleaned = metrics.counter(name + ".cleaned");
        KStream<String, R> deduped = builder.stream(raw(name), Consumed.with(Serdes.String(), raw))
            .processValues(Dedupe<R>::new, SEEN_STORE);
        pipeline.check(builder, deduped, serdes)
            .split()
            .branch((key, c) -> c.failedRule() != null, Branched.withConsumer(rejected -> rejected
                .processValues(() -> new Reject<R, C>(name, metrics))
                .to(dlq(name), Produced.with(Serdes.String(), raw))))
            .defaultBranch(Branched.withConsumer(valid -> valid
                .mapValues(Checked::clean)
                .peek((key, record) -> cleaned.increment())
                .to(clean(name), Produced.with(Serdes.String(), clean))));
        return builder.build();
    }

    /** Drops records whose key was already seen within the window, i.e. ingest's restart duplicates. */
    private static final class Dedupe<R> implements FixedKeyProcessor<String, R, R> {
        private FixedKeyProcessorContext<String, R> context;
        private WindowStore<String, Long> seen;

        @Override
        public void init(FixedKeyProcessorContext<String, R> context) {
            this.context = context;
            this.seen = context.getStateStore(SEEN_STORE);
        }

        @Override
        public void process(FixedKeyRecord<String, R> record) {
            long time = record.timestamp();
            long window = DEDUPE_WINDOW.toMillis();
            try (var earlier = seen.fetch(record.key(), time - window, time + window)) {
                if (earlier.hasNext()) {
                    return;
                }
            }
            seen.put(record.key(), time, time);
            context.forward(record);
        }
    }

    /** Unwraps the original record and adds the "rule" header. */
    private static final class Reject<R, C> implements FixedKeyProcessor<String, Checked<R, C>, R> {
        private final String pipeline;
        private final MeterRegistry metrics;
        private FixedKeyProcessorContext<String, R> context;

        Reject(String pipeline, MeterRegistry metrics) {
            this.pipeline = pipeline;
            this.metrics = metrics;
        }

        @Override
        public void init(FixedKeyProcessorContext<String, R> context) {
            this.context = context;
        }

        @Override
        public void process(FixedKeyRecord<String, Checked<R, C>> record) {
            String rule = record.value().failedRule();
            metrics.counter(pipeline + ".rejected", "rule", rule).increment();
            record.headers().add("rule", rule.getBytes(UTF_8));
            context.forward(record.withValue(record.value().raw()));
        }
    }
}
