package xenny;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serde;

/** Gives a pipeline serdes for its own extra topics; tests swap in ones that need no registry. */
public interface SerdeFactory {
    <T extends SpecificRecord> Serde<T> of(Class<T> type);
}
