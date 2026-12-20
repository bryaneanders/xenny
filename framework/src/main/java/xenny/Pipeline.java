package xenny;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;

/**
 * What a dataset plugs into the framework: how to read its files and how to check its records.
 * The framework does the rest (polling, the ledger, dedupe, the DLQ, metrics) and finds the
 * implementation through META-INF/services/xenny.Pipeline.
 *
 * @param <R> the raw record, written to raw.NAME and, when rejected, to dlq.NAME
 * @param <C> the clean record, written to clean.NAME
 */
public interface Pipeline<R extends SpecificRecord, C extends SpecificRecord> {

    /** Names the pipeline's topics, metrics and consumer groups, e.g. "trips". */
    String name();

    /** Opens a downloaded landing file. sourceFile is its object key. */
    RecordReader<R> open(Path file, String sourceFile, Instant ingestedAt) throws RecordReader.BadFileException;

    /** Runs once before cleaning starts, e.g. to load reference data. registry is the serde config. */
    default void prepare(String bootstrap, Map<String, Object> registry) throws Exception {}

    /** Validates and enriches deduplicated raw records. May add its own tables to the builder. */
    KStream<String, Checked<R, C>> check(StreamsBuilder builder, KStream<String, R> raw, SerdeFactory serdes);
}
