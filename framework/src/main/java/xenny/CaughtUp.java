package xenny;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;

/** Tells a run-once stage when to stop: when a consumer group has committed every record in a topic. */
public final class CaughtUp {

    public static boolean check(Admin admin, String group, String topic) throws Exception {
        return behind(end(admin, topic), committed(admin, group)) == 0;
    }

    /** The end offset of each partition. */
    public static Map<TopicPartition, Long> end(Admin admin, String topic) throws Exception {
        List<TopicPartition> partitions = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic)
            .partitions().stream().map(p -> new TopicPartition(topic, p.partition())).toList();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        partitions.forEach(p -> latest.put(p, OffsetSpec.latest()));

        Map<TopicPartition, Long> end = new HashMap<>();
        admin.listOffsets(latest).all().get().forEach((p, info) -> end.put(p, info.offset()));
        return end;
    }

    /** The offsets the group has committed. A group that doesn't exist yet has none. */
    public static Map<TopicPartition, Long> committed(Admin admin, String group) throws Exception {
        Map<TopicPartition, Long> committed = new HashMap<>();
        admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().forEach((p, offset) -> {
            if (offset != null) {
                committed.put(p, offset.offset());
            }
        });
        return committed;
    }

    /** Records up to each target offset not yet committed. A partition with no commit counts from its start. */
    public static long behind(Map<TopicPartition, Long> target, Map<TopicPartition, Long> committed) {
        long behind = 0;
        for (var e : target.entrySet()) {
            behind += Math.max(0, e.getValue() - committed.getOrDefault(e.getKey(), 0L));
        }
        return behind;
    }
}
