package xenny;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class CaughtUpTest {

    private static final TopicPartition P0 = new TopicPartition("raw.trips", 0);
    private static final TopicPartition P1 = new TopicPartition("raw.trips", 1);

    @Test
    void countsRecordsNotYetCommitted() {
        assertEquals(0, CaughtUp.behind(Map.of(P0, 5L, P1, 7L), Map.of(P0, 5L, P1, 7L)));
        assertEquals(3, CaughtUp.behind(Map.of(P0, 5L, P1, 7L), Map.of(P0, 4L, P1, 5L)));
    }

    @Test
    void countsAPartitionWithNoCommitFromItsStart() {
        assertEquals(7, CaughtUp.behind(Map.of(P0, 5L, P1, 7L), Map.of(P0, 5L)));
        assertEquals(0, CaughtUp.behind(Map.of(P0, 0L), Map.of()));
    }

    @Test
    void ignoresCommitsPastTheTarget() {
        assertEquals(2, CaughtUp.behind(Map.of(P0, 5L, P1, 7L), Map.of(P0, 9L, P1, 5L)));
    }
}
