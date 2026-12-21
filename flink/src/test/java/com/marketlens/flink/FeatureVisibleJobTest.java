package com.marketlens.flink;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;
import static org.junit.jupiter.api.Assertions.*;

class FeatureVisibleJobTest {
    private static final String RUN = "b".repeat(32);
    private static final LocalDate DAY = LocalDate.of(2020, 4, 20);

    private static ObjectNode event(String kind, int seq) {
        return JSON.createObjectNode().put("schema_version", 1).put("run_id", RUN)
                .put("day", DAY.toString()).put("seq", seq).put("kind", kind);
    }

    private static ObjectNode seed() {
        ObjectNode input = event("seed", 0);
        input.putArray("codes").add("A").add("B").add("C");
        var history = input.putArray("history");
        for (int i = 0; i < 60; i++) {
            var prices = history.addObject().put("date", DAY.minusDays(60 - i).toString()).putObject("prices");
            prices.put("A", 90.0 + i % 5);
            prices.put("B", 30.0 + i % 7);
            if (i != 59) prices.put("C", 20.0 + i % 3);
        }
        return input;
    }

    private static String quote(int seq) {
        String code = "ABC".substring((seq - 1) % 3, (seq - 1) % 3 + 1);
        return event("quote", seq).put("code", code)
                .put("revision", (seq - 1) / 3 + 1).put("value", 10.0 + seq).toString();
    }

    private static byte[] snapshot(BenchmarkIncrementalJob.Day day) throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(day);
        }
        return bytes.toByteArray();
    }

    private static String withoutTiming(String raw) throws Exception {
        ObjectNode result = (ObjectNode) JSON.readTree(raw);
        assertTrue(result.remove("compute_ns").isIntegralNumber());
        return result.toString();
    }

    @Test
    void isolatedRedisAndCheckpointAreMandatory() {
        var args = new LinkedHashMap<>(Map.of("runId", RUN, "sessionId", FeatureVisibleJob.SESSION,
                "inputTopic", "marketlens.rt." + RUN + ".feature-in", "groupId", "marketlens-flink-" + RUN,
                "checkpointInterval", "5000", "checkpointDir", "file:///checkpoints",
                "bootstrapServers", "kafka:9092", "redisHost", "redis", "redisPort", "6379", "redisBatch", "256"));
        FeatureVisibleJob.requireIsolated(ParameterTool.fromMap(args));
        for (String key : new String[]{"runId", "sessionId", "inputTopic", "groupId", "checkpointInterval",
                "redisHost", "redisPort", "redisBatch"}) {
            var wrong = new LinkedHashMap<>(args);
            wrong.put(key, key.equals("redisHost") ? " " : "0");
            assertThrows(IllegalArgumentException.class, () ->
                    FeatureVisibleJob.requireIsolated(ParameterTool.fromMap(wrong)), key);
        }
    }

    @Test
    void boundedCursorMatchesOriginalAndSurvivesJavaSnapshot() throws Exception {
        var original = new BenchmarkIncrementalJob.Day(RUN);
        var bounded = new BenchmarkIncrementalJob.Day(RUN, false);
        assertNull(original.accept(seed().toString(), true));
        assertNull(bounded.accept(seed().toString(), true));
        for (int seq = 1; seq <= 1000; seq++) {
            assertEquals(withoutTiming(original.accept(quote(seq), true)),
                    withoutTiming(bounded.accept(quote(seq), true)));
        }
        assertEquals(1001, bounded.accepted());
        assertNull(bounded.accept(quote(1000), true));

        var bytes = snapshot(bounded);
        BenchmarkIncrementalJob.Day restored;
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            restored = (BenchmarkIncrementalJob.Day) input.readObject();
        }
        assertEquals(1001, restored.accepted());
        String expected = withoutTiming(original.accept(quote(1001), true));
        assertEquals(expected, withoutTiming(bounded.accept(quote(1001), true)));
        assertEquals(expected, withoutTiming(restored.accept(quote(1001), true)));
    }

    @Test
    void boundedSnapshotDoesNotGrowWithProcessedSequence() throws Exception {
        var day = new BenchmarkIncrementalJob.Day(RUN, false);
        day.accept(seed().toString(), true);
        for (int seq = 1; seq <= 100; seq++) day.accept(quote(seq), true);
        int initial = snapshot(day).length;
        for (int seq = 101; seq <= 1000; seq++) day.accept(quote(seq), true);
        assertEquals(initial, snapshot(day).length);
    }

    @Test
    void redisKeysAreRunScopedAndContentAddressed() {
        assertEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key(RUN, "payload"));
        assertNotEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key(RUN, "changed"));
        assertNotEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key("c".repeat(32), "payload"));
        assertTrue(RedisFeatureSink.key(RUN, "payload").startsWith(RedisFeatureSink.prefix(RUN) + ":"));
        assertEquals(RedisFeatureSink.prefix(RUN) + ":events", RedisFeatureSink.channel(RUN));
    }
}
