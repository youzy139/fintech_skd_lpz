package com.marketlens.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;
import static org.junit.jupiter.api.Assertions.*;

class BenchmarkIncrementalJobTest {
    private static final String RUN = "a".repeat(32);
    private static final LocalDate DAY = LocalDate.of(2020, 4, 20);

    private static ObjectNode event(String kind, int seq) {
        return JSON.createObjectNode().put("schema_version", 1).put("run_id", RUN)
                .put("day", DAY.toString()).put("seq", seq).put("kind", kind);
    }

    private static ObjectNode seed() {
        var input = event("seed", 0);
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

    private static ObjectNode quote(int seq, String code, int revision, double value) {
        return event("quote", seq).put("code", code).put("revision", revision).put("value", value);
    }

    private static ObjectNode reference(JsonNode prefix, Map<String, Double> current) throws Exception {
        MarketDayEvent event = new MarketDayEvent();
        event.eventTime = DAY.toString();
        event.payload = new MarketDayEvent.Payload();
        event.payload.observations = new ArrayList<>();
        current.forEach((code, price) -> {
            var observation = new AssetObservation();
            observation.code = code;
            observation.value = price;
            event.payload.observations.add(observation);
        });
        var codes = new HashSet<String>();
        var rows = ReplayFeatureShadow.readHistory(event, prefix, codes);
        return ReplayFeatureShadow.append(event, codes, rows);
    }

    @Test
    void isolatedTopicsAndCheckpointAreMandatory() {
        String prefix = "marketlens.rt." + RUN + ".inc-";
        var args = new LinkedHashMap<>(Map.of("runId", RUN, "sessionId", "rt-incremental-v1",
                "inputTopic", prefix + "in", "outputTopic", prefix + "out", "previewTopic", prefix + "preview",
                "groupId", "marketlens-flink-" + RUN, "checkpointInterval", "5000"));
        BenchmarkIncrementalJob.requireIsolated(ParameterTool.fromMap(args));
        for (String key : args.keySet()) {
            var wrong = new LinkedHashMap<>(args);
            wrong.put(key, "1000");
            assertThrows(IllegalArgumentException.class, () ->
                    BenchmarkIncrementalJob.requireIsolated(ParameterTool.fromMap(wrong)));
        }
    }

    @Test
    void eachRevisionMatchesFullDailyPathIncludingMissingPriorAndNegativeClose() throws Exception {
        var day = new BenchmarkIncrementalJob.Day(RUN);
        var prefix = seed();
        assertNull(day.accept(prefix.toString(), true));
        var prices = new LinkedHashMap<String, Double>();
        for (int i = 1; i <= 90; i++) {
            String code = "CAB".substring((i - 1) % 3, (i - 1) % 3 + 1);
            double value = i % 11 == 0 ? -13.1 : 10.0 + i;
            prices.put(code, value);
            var emitted = JSON.readTree(day.accept(quote(i, code, i, value).toString(), true));
            assertEquals(i, emitted.get("seq").intValue());
            assertTrue(emitted.get("compute_ns").longValue() >= 0);
            var actual = emitted.get("features");
            assertEquals(6, actual.size());
            assertTrue(actual.get("sample_count").isInt());
            if (i == 1) assertEquals(0, actual.get("sample_count").intValue());
            reference(prefix, prices).fields().forEachRemaining(f -> {
                JsonNode valueNode = actual.required(f.getKey());
                if (f.getValue().isNull()) assertTrue(valueNode.isNull(), f.getKey());
                else assertEquals(f.getValue().doubleValue(), valueNode.doubleValue(), 1e-12, f.getKey());
            });
        }
    }

    @Test
    void recoveryRebuildsWithoutReemittingOrDoubleCounting() throws Exception {
        var live = new BenchmarkIncrementalJob.Day(RUN);
        var restored = new BenchmarkIncrementalJob.Day(RUN);
        var events = new String[]{seed().toString(), quote(1, "A", 1, 9).toString(),
                quote(2, "B", 1, 21).toString(), quote(3, "A", 2, 11).toString()};
        for (String raw : events) {
            live.accept(raw, true);
            assertNull(restored.accept(raw, false));
        }
        for (String raw : events) assertNull(restored.accept(raw, true));
        assertEquals(events.length, restored.accepted());
        String next = quote(4, "B", 2, 25).toString();
        assertEquals(JSON.readTree(live.accept(next, true)).get("features"),
                JSON.readTree(restored.accept(next, true)).get("features"));
    }

    @Test
    void rejectsFutureHistoryAndCrossRunOrConflictingInputs() throws Exception {
        var future = seed();
        ((ObjectNode) future.get("history").get(59)).put("date", DAY.toString());
        assertThrows(IllegalArgumentException.class, () ->
                new BenchmarkIncrementalJob.Day(RUN).accept(future.toString(), true));
        var day = new BenchmarkIncrementalJob.Day(RUN);
        String first = quote(1, "A", 1, 42).toString();
        assertThrows(IllegalArgumentException.class, () -> day.accept(first, true));
        day.accept(seed().toString(), true);
        day.accept(first, true);
        for (var invalid : new ObjectNode[]{quote(2, "B", 1, 1).put("run_id", "b".repeat(32)),
                quote(2, "A", 1, 1), quote(1, "A", 1, 43), quote(3, "B", 1, 3), quote(2, "D", 1, 3),
                quote(2, "B", 1, 3).put("day", DAY.plusDays(1).toString()), quote(2, "B", 1, Double.NaN)}) {
            assertThrows(IllegalArgumentException.class, () -> day.accept(invalid.toString(), true));
        }
        assertEquals(2, day.accepted());
    }
}
