package xenny.cleaner;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/** Tells a --once run when to stop: when the consumer group has committed every record in the topic. */
final class CaughtUp {

    static boolean check(Admin admin, String group, String topic) throws Exception {
        List<TopicPartition> partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic)
            .partitions().stream().map(p -> new TopicPartition(topic, p.partition())).toList();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        partitions.forEach(p -> latest.put(p, OffsetSpec.latest()));

        Map<TopicPartition, Long> end = new HashMap<>();
        admin.listOffsets(latest).all().get().forEach((p, info) -> end.put(p, info.offset()));
        Map<TopicPartition, Long> committed = new HashMap<>();
        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().forEach((p, offset) -> {
            if (offset != null) {
                committed.put(p, offset.offset());
            }
        });
        return behind(end, committed) == 0;
    }

    /** Records not yet committed. A partition with no commit counts from its start. */
    static long behind(Map<TopicPartition, Long> end, Map<TopicPartition, Long> committed) {
        long behind = 0;
        for (var e : end.entrySet()) {
            behind += e.getValue() - committed.getOrDefault(e.getKey(), 0L);
        }
        return behind;
    }
}
