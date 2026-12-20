package xenny.sink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import xenny.CaughtUp;

/**
 * Starts a batch's sink connectors in its own Kafka Connect, and returns once each has committed
 * everything in its topic to its table. Configured from environment variables.
 */
public final class SinkRunner {

    private static final Logger log = LoggerFactory.getLogger(SinkRunner.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    public static void run() throws Exception {
        String bootstrap = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        String connect = System.getenv("CONNECT_URL");
        // Connector name -> its configuration.
        Map<String, Map<String, Object>> connectors =
            JSON.readValue(System.getenv("CONNECTORS"), new TypeReference<>() {});
        String run = UUID.randomUUID().toString();

        Map<String, Object> clientConfig = Map.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
            ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        try (var admin = Admin.create(Map.<String, Object>of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap));
             var consumer = new KafkaConsumer<byte[], byte[]>(clientConfig)) {
            Map<String, String> controlTopics = new HashMap<>();
            for (var connector : connectors.entrySet()) {
                // The sink skips files announced below the control-topic offset its table last recorded.
                // This Kafka is new and its offsets start at 0, so a topic name used by an earlier run
                // would make the sink drop this run's rows. A new name each run has no such record.
                String control = "control." + connector.getKey() + "." + run;
                admin.createTopics(List.of(new NewTopic(control, 1, (short) 1))).all().get();
                controlTopics.put(connector.getKey(), control);

                Map<String, Object> config = new HashMap<>(connector.getValue());
                config.put("iceberg.control.topic", control);
                send("PUT", connect + "/connectors/" + connector.getKey() + "/config", JSON.writeValueAsString(config));
                log.info("Started {}", connector.getKey());
            }
            // The sink task commits its place in the topic as it hands its data files to the coordinator.
            for (var connector : connectors.entrySet()) {
                String name = connector.getKey();
                String group = "connect-" + name;
                String topic = connector.getValue().get("topics").toString();
                Map<TopicPartition, Long> records = lastRecords(consumer, topic);
                await(connect, name, () -> CaughtUp.behind(records, CaughtUp.committed(admin, group)));
            }
            // The coordinator commits its place in the control topic only after committing to the table.
            Map<String, Map<TopicPartition, Long>> handedOver = new HashMap<>();
            for (var control : controlTopics.entrySet()) {
                handedOver.put(control.getKey(), CaughtUp.end(admin, control.getValue()));
            }
            for (String name : connectors.keySet()) {
                String group = "connect-" + name + "-coord";
                await(connect, name, () -> CaughtUp.behind(handedOver.get(name), CaughtUp.committed(admin, group)));
                log.info("{} has committed everything to its table", name);
            }
        }
    }

    /**
     * The offset after the last record in each partition. Not the end offset: a topic written in
     * transactions ends with a commit marker, and the sink never commits past its last record.
     */
    static Map<TopicPartition, Long> lastRecords(Consumer<?, ?> consumer, String topic) {
        Map<TopicPartition, Long> last = new HashMap<>();
        for (PartitionInfo info : consumer.partitionsFor(topic)) {
            var partition = new TopicPartition(topic, info.partition());
            consumer.assign(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long found = 0;
            // Read from a little before the end, then from further back, until a record turns up.
            for (long back = 1, from = end; found == 0 && from > 0; back *= 2) {
                from = Math.max(0, end - back);
                consumer.seek(partition, from);
                while (consumer.position(partition) < end) {
                    for (var record : consumer.poll(Duration.ofSeconds(1)).records(partition)) {
                        found = record.offset() + 1;
                    }
                }
            }
            last.put(partition, found);
        }
        return last;
    }

    private interface Behind {
        long records() throws Exception;
    }

    /** Waits until nothing is behind, failing if the connector or its task has failed. */
    private static void await(String connect, String name, Behind behind) throws Exception {
        while (behind.records() > 0) {
            String status = send("GET", connect + "/connectors/" + name + "/status", null);
            if (status.contains("\"FAILED\"")) {
                throw new IllegalStateException(name + " failed: " + status);
            }
            Thread.sleep(2000);
        }
    }

    /** Returns the response body; fails on an error status, except a status not there yet. */
    private static String send(String method, String url, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url))
            .header("Content-Type", "application/json")
            .method(method, body == null
                ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
            .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() >= 300 && !(method.equals("GET") && response.statusCode() == 404)) {
            throw new IllegalStateException(method + " " + url + ": " + response.statusCode() + " " + response.body());
        }
        return response.body();
    }
}
