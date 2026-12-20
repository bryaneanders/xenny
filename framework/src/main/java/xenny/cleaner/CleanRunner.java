package xenny.cleaner;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.sun.net.httpserver.HttpServer;
import io.apicurio.registry.serde.avro.AvroSerde;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.binder.kafka.KafkaStreamsMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import xenny.CaughtUp;
import xenny.Pipeline;
import xenny.SerdeFactory;

/** The clean stage: raw topic -> clean and DLQ topics. Configured from environment variables. */
public final class CleanRunner {

    private static final Logger log = LoggerFactory.getLogger(CleanRunner.class);

    /** With once, returns when everything in the raw topic has been cleaned; otherwise runs until stopped. */
    public static <R extends SpecificRecord, C extends SpecificRecord> void run(Pipeline<R, C> pipeline, boolean once)
            throws Exception {
        String name = pipeline.name();
        String bootstrap = env("KAFKA_BOOTSTRAP_SERVERS");
        Map<String, Object> serde = Map.of(
            "apicurio.registry.url", env("REGISTRY_URL"),
            // Schemas are registered from git, not the app. A batch sets this for its own, empty registry.
            "apicurio.registry.auto-register", "true".equals(System.getenv("REGISTRY_AUTO_REGISTER")),
            // Match our schema to the registered one regardless of JSON formatting.
            "apicurio.registry.canonicalize", true,
            "apicurio.registry.use-specific-avro-reader", true);

        // Before starting, so reference data is complete when the first record is checked.
        pipeline.prepare(bootstrap, serde);

        // Raw records written to the DLQ keep the raw topic's schema rather than looking up the DLQ's.
        Map<String, Object> rawSerde = new HashMap<>(serde);
        rawSerde.put("apicurio.registry.artifact.artifact-id", Cleaner.raw(name) + "-value");
        SerdeFactory serdes = new SerdeFactory() {
            @Override
            public <T extends SpecificRecord> Serde<T> of(Class<T> type) {
                return avro(serde);
            }
        };

        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, name + "-cleaner");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        // Reads, state updates and writes commit together in one transaction.
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.STATE_DIR_CONFIG, env("STATE_DIR"));
        props.put(StreamsConfig.producerPrefix(ProducerConfig.COMPRESSION_TYPE_CONFIG), "zstd");

        var metrics = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        var topology = Cleaner.build(
            pipeline, CleanRunner.<R>avro(rawSerde), CleanRunner.<C>avro(serde), serdes, metrics);
        var streams = new KafkaStreams(topology, props);
        new KafkaStreamsMetrics(streams).bindTo(metrics);
        serveMetrics(metrics);

        var stopped = new CountDownLatch(1);
        streams.setStateListener((now, before) -> {
            log.info("State {} -> {}", before, now);
            if (now == KafkaStreams.State.ERROR || now == KafkaStreams.State.NOT_RUNNING) {
                stopped.countDown();
            }
        });
        // On SIGTERM: finish the current batch and commit. Kubernetes force-kills after 30s, so stay under that.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close(Duration.ofSeconds(20))));
        streams.start();

        if (once) {
            Map<String, Object> adminConfig = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            try (var admin = Admin.create(adminConfig)) {
                while (!stopped.await(2, TimeUnit.SECONDS)) {
                    if (CaughtUp.check(admin, name + "-cleaner", Cleaner.raw(name))) {
                        // The run's only record of its rejects: their topic goes when the batch's Kafka does.
                        double rejected = metrics.find(name + ".rejected").counters().stream()
                            .mapToDouble(Counter::count).sum();
                        log.info("Caught up with {}: {} cleaned, {} rejected", Cleaner.raw(name),
                            (long) metrics.counter(name + ".cleaned").count(), (long) rejected);
                        streams.close(Duration.ofSeconds(20));
                        return;
                    }
                }
            }
        }
        // Runs until shut down or an unrecoverable error; exiting lets Kubernetes restart the pod.
        stopped.await();
        System.exit(1);
    }

    /** Serves Prometheus metrics on :8080/metrics. */
    private static void serveMetrics(PrometheusMeterRegistry metrics) throws Exception {
        var server = HttpServer.create(new InetSocketAddress(8080), 0);
        server.createContext("/metrics", exchange -> {
            byte[] body = metrics.scrape().getBytes(UTF_8);
            // Prometheus 3 rejects a scrape that has no Content-Type.
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
    }

    private static <T> AvroSerde<T> avro(Map<String, Object> config) {
        var serde = new AvroSerde<T>();
        serde.configure(config, false);
        return serde;
    }

    private static String env(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing environment variable " + name);
        }
        return value;
    }
}
