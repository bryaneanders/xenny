package xenny.ingest;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.apicurio.registry.serde.avro.AvroKafkaDeserializer;
import io.apicurio.registry.serde.avro.AvroKafkaSerializer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import xenny.Pipeline;

/** The ingest stage: landing files -> raw topic. Configured from environment variables. */
public final class IngestRunner {

    private static final Logger log = LoggerFactory.getLogger(IngestRunner.class);

    /**
     * With once, ingests the files waiting now and returns; otherwise polls forever.
     * A path narrows a once run to one file or folder in the bucket; null means the landing prefix.
     */
    public static void run(Pipeline<?, ?> pipeline, boolean once, String path) throws Exception {
        Duration pollInterval = Duration.ofSeconds(Long.parseLong(env("POLL_SECONDS", "10")));
        withIngestor(pipeline, ingestor -> {
            if (once) {
                if (path == null) {
                    ingestor.pollOnce();
                } else {
                    ingestor.ingestPath(path);
                }
                return;
            }
            while (true) {
                try {
                    ingestor.pollOnce();
                } catch (Exception e) {
                    // Files stay in place and are retried on the next poll.
                    log.error("Poll failed", e);
                }
                Thread.sleep(pollInterval);
            }
        });
    }

    /** Moves every file in the ledger to processed/: the end of a batch whose ingest ran with KEEP_FILES. */
    public static void fileIngested(Pipeline<?, ?> pipeline) throws Exception {
        withIngestor(pipeline, Ingestor::fileIngested);
    }

    private interface Task {
        void run(Ingestor ingestor) throws Exception;
    }

    private static void withIngestor(Pipeline<?, ?> pipeline, Task task) throws Exception {
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", null);

        Map<String, Object> serde = Map.of(
            "apicurio.registry.url", env("REGISTRY_URL", null),
            // Schemas are registered from git, not the app. A batch sets this for its own, empty registry.
            "apicurio.registry.auto-register", Boolean.parseBoolean(env("REGISTRY_AUTO_REGISTER", "false")),
            // Match our schema to the registered one regardless of JSON formatting.
            "apicurio.registry.canonicalize", true,
            "apicurio.registry.use-specific-avro-reader", true);

        Map<String, Object> producerConfig = new HashMap<>(serde);
        producerConfig.putAll(Map.of(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            // can save the same record multiple times without extra application
            ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
            // message successfully written when all replicas acknowledge
            ProducerConfig.ACKS_CONFIG, "all",
            ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd",
            // max ms waited before sending request to broker
            ProducerConfig.LINGER_MS_CONFIG, 20,
            // max number of records before sending request to broker
            ProducerConfig.BATCH_SIZE_CONFIG, 256 * 1024,
            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, AvroKafkaSerializer.class));

        Map<String, Object> consumerConfig = new HashMap<>(serde);
        consumerConfig.putAll(Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            // don't periodically commit offsets in the background
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AvroKafkaDeserializer.class));

        // Credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
        S3Client s3 = S3Client.builder()
            .endpointOverride(URI.create(env("S3_ENDPOINT", null)))
            .region(Region.US_EAST_1)
            .forcePathStyle(true)
            .build();

        // Every pipeline's ledger topic shares one registered schema, whatever the topic is called.
        Map<String, Object> ledgerConfig = new HashMap<>(producerConfig);
        ledgerConfig.put("apicurio.registry.artifact.artifact-id", "ingest.ledger-value");

        try (var producer = new KafkaProducer<String, Object>(producerConfig);
             var ledgerProducer = new KafkaProducer<String, Object>(ledgerConfig)) {
            Ledger ledger = Ledger.load(consumerConfig, ledgerProducer, env("LEDGER_TOPIC", null));
            log.info("Loaded ledger with {} files", ledger.size());

            var ingestor = new Ingestor(pipeline, s3, env("S3_BUCKET", null), env("S3_PREFIX", null), producer,
                env("TOPIC", "raw." + pipeline.name()), ledger, Path.of(env("WORK_DIR", "/tmp")),
                Boolean.parseBoolean(env("KEEP_FILES", "false")));
            task.run(ingestor);
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            if (defaultValue == null) {
                throw new IllegalStateException("Missing environment variable " + name);
            }
            return defaultValue;
        }
        return value;
    }
}
