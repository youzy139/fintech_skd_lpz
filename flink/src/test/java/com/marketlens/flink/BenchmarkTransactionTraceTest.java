package com.marketlens.flink;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;
import static org.junit.jupiter.api.Assertions.*;

class BenchmarkTransactionTraceTest {
    @Test
    void cannotSkipShuffleOutsideSingleTaskTransactionProbe() {
        assertThrows(IllegalArgumentException.class, () -> DailyWindowJob.main(
                new String[]{"--benchmarkChainWindows", "true"}));
        BenchmarkTransactionTrace.requireSingleTask(1, 1);
        assertThrows(IllegalArgumentException.class, () -> BenchmarkTransactionTrace.requireSingleTask(1, 2));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkTransactionTrace.requireSingleTask(2, 1));
        assertThrows(IllegalArgumentException.class, () -> BenchmarkTransactionTrace.requireSingleTask(2, 2));
    }

    @Test
    void rejectsProbeOutsideIsolatedResidentMode() {
        assertThrows(IllegalArgumentException.class, () -> DailyWindowJob.main(
                new String[]{"--benchmarkTransactionVisibility", "true"}));
        assertThrows(IllegalArgumentException.class, () -> DailyWindowJob.main(
                new String[]{"--benchmarkTransactionVisibility", "true", "--benchmarkSecondRun", "b".repeat(32),
                        "--benchmarkTickParallelism", "2"}));
    }

    @Test
    void windowStampCrossesKeyBoundaryWithoutChangingBusinessFields() throws Exception {
        MarketDayEvent event = new MarketDayEvent();
        event.eventId = "day";
        event.runId = "run";
        event.eventType = "market.replay.day.v1";
        event.eventTime = "2020-01-03";
        event.sessionId = "s";
        event.source = "real";
        event.schemaVersion = 1;
        event.windowStart = 100;
        event.windowEnd = 200;
        event.assetCount = event.inputRecords = 39;
        event.payload = new MarketDayEvent.Payload();
        event.payload.shadowContext = "rolling";
        ObjectNode original = JSON.valueToTree(event);
        var serializer = TypeInformation.of(MarketDayEvent.class)
                .createSerializer(new ExecutionConfig().getSerializerConfig());
        DataOutputSerializer buffer = new DataOutputSerializer(128);
        serializer.serialize(BenchmarkTransactionTrace.stamp(event, 199L), buffer);
        var copy = serializer.deserialize(new DataInputDeserializer(buffer.getCopyOfBuffer()));
        ObjectNode actual = JSON.valueToTree(copy);
        assertEquals(199, actual.remove("watermark_ms").longValue());
        assertTrue(actual.remove("window_emitted_ms").longValue() > 0);
        assertEquals("rolling", copy.payload.shadowContext);
        assertEquals(original, actual);
        assertEquals(original, JSON.valueToTree(event));
    }
}
