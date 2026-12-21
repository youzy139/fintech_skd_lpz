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
        return seed(DAY);
    }

    private static ObjectNode seed(LocalDate day) {
        ObjectNode input = JSON.createObjectNode().put("schema_version", 1).put("run_id", RUN)
                .put("day", day.toString()).put("seq", 0).put("kind", "seed");
        input.putArray("codes").add("A").add("B").add("C");
        var history = input.putArray("history");
        for (int i = 0; i < 60; i++) {
            var prices = history.addObject().put("date", day.minusDays(60 - i).toString()).putObject("prices");
            prices.put("A", 90.0 + i % 5);
            prices.put("B", 30.0 + i % 7);
            if (i != 59) prices.put("C", 20.0 + i % 3);
        }
        return input;
    }

    private static ObjectNode trigger(int version, long featureSeq) {
        return trigger(DAY, version, featureSeq);
    }

    private static ObjectNode trigger(LocalDate day, int version, long featureSeq) {
        return JSON.createObjectNode().put("schema_version", 1).put("run_id", RUN)
                .put("day", day.toString()).put("kind", "state_trigger")
                .put("state_version", version).put("feature_seq", featureSeq);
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
    void stateTriggerIsAcceptedOnlyForClosedBoundedSequence() throws Exception {
        var strict = new BenchmarkIncrementalJob.Day(RUN);
        assertNull(strict.accept(seed().toString(), true));
        for (int seq = 1; seq <= 3; seq++) strict.accept(quote(seq), true);
        assertThrows(IllegalArgumentException.class, () -> strict.accept(trigger(1, 3).toString(), true));

        var day = new BenchmarkIncrementalJob.Day(RUN, false, true);
        assertNull(day.accept(seed().toString(), true));
        assertThrows(IllegalArgumentException.class, () -> day.accept(trigger(1, 0).toString(), true));
        for (int seq = 1; seq <= 3; seq++) day.accept(quote(seq), true);
        assertThrows(IllegalArgumentException.class, () -> day.accept(trigger(1, 2).toString(), true));
        assertThrows(IllegalArgumentException.class, () -> day.accept(trigger(0, 3).toString(), true));
        assertThrows(IllegalArgumentException.class, () -> day.accept(trigger(1, 3).put("extra", 1).toString(), true));

        String first = day.accept(trigger(1, 3).toString(), true);
        ObjectNode output = (ObjectNode) JSON.readTree(first);
        assertEquals("state_trigger", output.get("kind").textValue());
        assertEquals(3, output.get("feature_seq").intValue());
        assertEquals(1, output.get("state_version").intValue());
        assertEquals(6, output.get("features").size());
        assertTrue(output.get("features").get("volatility").isNumber());
        assertEquals(first, day.accept(trigger(1, 3).toString(), true));
    }

    @Test
    void multiDaySeedsAdvanceCursorAndRejectNonIncreasingDays() throws Exception {
        LocalDate next = DAY.plusDays(1);
        var first = new BenchmarkIncrementalJob.Day(RUN, false, true);
        first.accept(seed().toString(), true);
        for (int seq = 1; seq <= 3; seq++) first.accept(quote(seq), true);
        assertNotNull(first.accept(trigger(1, 3).toString(), true));
        final var nextDay = FeatureVisibleJob.prepareSeed(first, seed(next).toString(), RUN);
        assertNull(nextDay.accept(seed(next).toString(), true));
        for (int seq = 1; seq <= 3; seq++) {
            String code = "ABC".substring((seq - 1) % 3, (seq - 1) % 3 + 1);
            nextDay.accept(JSON.createObjectNode().put("schema_version", 1).put("run_id", RUN)
                    .put("day", next.toString()).put("seq", seq).put("kind", "quote")
                    .put("code", code).put("revision", 1).put("value", 10.0 + seq).toString(), true);
        }
        ObjectNode output = (ObjectNode) JSON.readTree(nextDay.accept(trigger(next, 1, 3).toString(), true));
        assertEquals(next.toString(), output.get("day").textValue());
        assertTrue(output.get("features").get("volatility").isNumber());
        assertThrows(IllegalArgumentException.class,
                () -> FeatureVisibleJob.prepareSeed(nextDay, seed(DAY).toString(), RUN));
    }

    @Test
    void redisKeysAreRunScopedAndContentAddressed() {
        assertEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key(RUN, "payload"));
        assertNotEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key(RUN, "changed"));
        assertNotEquals(RedisFeatureSink.key(RUN, "payload"), RedisFeatureSink.key("c".repeat(32), "payload"));
        assertTrue(RedisFeatureSink.key(RUN, "payload").startsWith(RedisFeatureSink.prefix(RUN) + ":"));
        assertEquals(RedisFeatureSink.prefix(RUN) + ":events", RedisFeatureSink.channel(RUN));
        assertEquals(RedisFeatureSink.prefix(RUN) + ":state-triggers", RedisFeatureSink.triggerChannel(RUN));
        assertEquals(RedisFeatureSink.triggerChannel(RUN),
                RedisFeatureSink.channelFor(RUN, "{\"kind\":\"state_trigger\"}"));
        assertEquals(RedisFeatureSink.channel(RUN),
                RedisFeatureSink.channelFor(RUN, "{\"kind\":\"quote\"}"));
    }
}
