package com.marketlens.flink;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.marketlens.flink.PartitionedIncrementalJob.Input;
import com.marketlens.flink.PartitionedIncrementalJob.PartitionedDay;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import static java.nio.charset.StandardCharsets.UTF_8;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class PartitionedIncrementalJobTest {
    private static final String RUN = "a".repeat(32);
    private static final LocalDate DAY = LocalDate.of(2020, 4, 20);

    private static ObjectNode event(String kind, int seq) {
        return PartitionedIncrementalJob.JSON.createObjectNode()
                .put("schema_version", 1).put("run_id", RUN).put("day", DAY.toString())
                .put("seq", seq).put("kind", kind);
    }

    private static ObjectNode seed() {
        ObjectNode input = event("seed", 0);
        input.putArray("codes").add("A").add("B").add("D");
        var history = input.putArray("history");
        for (int i = 0; i < 60; i++) {
            ObjectNode row = history.addObject();
            row.put("date", DAY.minusDays(60 - i).toString());
            ObjectNode prices = row.putObject("prices");
            prices.put("A", 90.0 + i % 5);
            prices.put("B", 30.0 + i % 7);
            if (i != 59) prices.put("D", 20.0 + i % 3);
        }
        input.putArray("partitions").add(0).add(1).add(2);
        return input;
    }


    private static final String TOPIC = "marketlens.rt." + RUN + ".inc-partitioned-in";
    private static final PartitionedIncrementalJob.Decode DECODER = new PartitionedIncrementalJob.Decode(RUN, TOPIC, 3);

    private static final class Capture<T> implements Collector<T> {
        final List<T> rows = new ArrayList<>();
        public void collect(T row) { rows.add(row); }
        public void close() {}
    }

    private static Input input(int partition, long offset, String raw, String key) throws IOException {
        var records = new Capture<Input>();
        DECODER.deserialize(new ConsumerRecord<>(TOPIC, partition, offset,
                key == null ? null : key.getBytes(UTF_8), raw.getBytes(UTF_8)), records);
        assertEquals(1, records.rows.size());
        return records.rows.get(0);
    }

    private static Input input(int partition, long offset, ObjectNode event) throws IOException {
        return input(partition, offset, event.toString(), event.path("code").textValue());
    }

    private static ObjectNode quote(int seq, String code, int revision) {
        return event("quote", seq).put("code", code).put("revision", revision).put("value", seq + 10.0)
                .put("event_time", DAY + "T09:30:00Z");
    }

    private static ObjectNode seal(int partition, Input... accepted) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        for (Input item : accepted) digest.update(item.raw);
        ObjectNode seal = event("seal", 0).put("partition", partition).put("count", accepted.length)
                .put("last_offset", accepted.length == 0 ? -1 : accepted[accepted.length - 1].offset)
                .put("digest", java.util.HexFormat.of().formatHex(digest.digest()));
        seal.remove("seq");
        return seal;
    }

    private static PartitionedDay seeded() throws IOException {
        var state = new PartitionedDay(RUN, 3);
        for (int i = 0; i < 3; i++) state.accept(input(i, 0, seed()), null);
        return state;
    }

    @Test
    void onlyUniqueLiveValidatedSeedsCountTowardsReadiness() throws Exception {
        var state = new PartitionedDay(RUN, 3);
        var out = new Capture<String>();
        state.accept(input(2, 0, seed()), out);
        assertEquals(1, state.liveSeeds);
        assertThrows(IllegalArgumentException.class, () -> state.accept(input(2, 0, seed()), out));
        assertEquals(1, state.liveSeeds);
        state.accept(input(0, 0, seed()), out);
        state.accept(input(1, 0, seed()), out);
        assertEquals(3, state.liveSeeds);
        assertTrue(out.rows.isEmpty());
        assertEquals(0, seeded().liveSeeds); // replaying managed state cannot signal fresh readiness
    }

    @Test
    void joinsOperatorArrivalToFirstAcceptedOffsetAndSharesExactPreviewClock(@TempDir Path directory) throws Exception {
        var state = seeded();
        var out = new Capture<String>();
        try (var operator = new SourceTrace.Operator(directory, RUN);
             var preview = new PreviewTrace.Ready(directory, RUN)) {
            state.sourceTrace = operator;
            state.trace = preview;
            state.accept(input(1, 1, quote(2, "A", 1)), out);
            state.accept(input(1, 2, quote(2, "A", 1)), out);
            assertTrue(out.rows.isEmpty());
            state.accept(input(0, 1, quote(1, "D", 1)), out);
        }
        assertEquals(2, out.rows.size());
        assertFalse(out.rows.get(1).contains("wall_ns"));
        try (var paths = Files.list(directory)) {
            var files = paths.toList();
            var rows = Files.readAllLines(files.stream().filter(p -> p.getFileName().toString().startsWith("operator-"))
                    .findFirst().orElseThrow());
            var ready = Files.readAllLines(files.stream().filter(p -> p.getFileName().toString().startsWith("ready-"))
                    .findFirst().orElseThrow());
            assertEquals(3, rows.size());
            assertTrue(rows.get(1).startsWith(RUN + ",1,0,1,"));
            assertTrue(rows.get(2).startsWith(RUN + ",2,1,1,"));
            assertTrue(Long.parseLong(rows.get(2).split(",")[4]) <= Long.parseLong(rows.get(1).split(",")[4]));
            for (int i = 1; i <= 2; i++) {
                String[] row = rows.get(i).split(",");
                assertEquals("1", row[5]);
                assertTrue(Long.parseLong(row[4]) <= Long.parseLong(row[6]));
                assertTrue(Long.parseLong(row[6]) <= Long.parseLong(row[7]));
                assertEquals(ready.get(i).split(",")[5], row[7]);
            }
        }
    }

    @Test
    void restoredPendingRecordDoesNotAcquireAnInventedArrival(@TempDir Path directory) throws Exception {
        var state = seeded();
        state.accept(input(1, 1, quote(2, "A", 1)), null);
        var out = new Capture<String>();
        try (var operator = new SourceTrace.Operator(directory, RUN)) {
            state.sourceTrace = operator;
            state.accept(input(0, 1, quote(1, "D", 1)), out);
        }
        assertEquals(2, out.rows.size());
        try (var paths = Files.list(directory)) {
            var rows = Files.readAllLines(paths.findFirst().orElseThrow());
            assertEquals(2, rows.size());
            assertTrue(rows.get(1).startsWith(RUN + ",1,0,1,"));
            assertTrue(Long.parseLong(rows.get(1).split(",")[7]) > 0);
        }
    }

    @Test
    void tracesOnlyLiveRevisionsAfterOrderingAndRetainsInputOffsets(@TempDir Path directory) throws Exception {
        var state = seeded();
        assertNull(state.trace);
        state.accept(input(1, 1, quote(1, "A", 1)), null);
        var output = new Capture<String>();
        long start = System.nanoTime();
        try (var trace = new PreviewTrace.Ready(directory, RUN)) {
            state.trace = trace;
            state.accept(input(1, 2, quote(3, "A", 2)), output);
            state.accept(input(1, 3, quote(3, "A", 2)), output);
            state.accept(input(0, 1, quote(2, "D", 1)), output);
        }
        long stop = System.nanoTime();
        assertEquals(2, output.rows.size());
        assertFalse(output.rows.get(0).contains("t1_ns"));
        try (var paths = Files.list(directory)) {
            var rows = Files.readAllLines(paths.findFirst().orElseThrow());
            assertEquals(3, rows.size());
            assertEquals("run_id,seq,input_partition,input_offset,t1_ns,t1_wall_ns", rows.get(0));
            assertTrue(rows.get(1).startsWith(RUN + ",2,0,1,"));
            assertTrue(rows.get(2).startsWith(RUN + ",3,1,2,"));
            for (String row : rows.subList(1, 3)) {
                String[] fields = row.split(",");
                long t1 = Long.parseLong(fields[4]);
                assertTrue(start <= t1 && t1 <= stop);
                assertTrue(Long.parseLong(fields[5]) > 0);
            }
        }
    }

    @Test
    void isolatedTopicsParallelismAndCheckpointAreMandatory() {
        String prefix = "marketlens.rt." + RUN + ".inc-partitioned-";
        var args = new LinkedHashMap<>(Map.of(
                "runId", RUN, "sessionId", "rt-incremental-partitioned-v1",
                "inputTopic", prefix + "in", "previewTopic", prefix + "preview",
                "outputTopic", prefix + "out", "groupId", "marketlens-flink-partitioned-" + RUN,
                "checkpointInterval", "5000", "partitionCount", "3", "parallelism", "3"));
        PartitionedIncrementalJob.requireIsolated(ParameterTool.fromMap(args));
        for (String key : List.of("sessionId", "inputTopic", "previewTopic", "outputTopic", "groupId", "checkpointInterval")) {
            var wrong = new LinkedHashMap<>(args);
            wrong.put(key, "wrong");
            assertThrows(IllegalArgumentException.class,
                    () -> PartitionedIncrementalJob.requireIsolated(ParameterTool.fromMap(wrong)));
        }
        args.put("bufferMs", "5");
        PartitionedIncrementalJob.requireIsolated(ParameterTool.fromMap(args));
        for (String key : List.of("parallelism", "partitionCount", "bufferMs", "checkpointInterval")) {
            var wrong = new LinkedHashMap<>(args);
            wrong.put(key, "1000");
            assertThrows(IllegalArgumentException.class, () ->
                    PartitionedIncrementalJob.requireIsolated(ParameterTool.fromMap(wrong)));
        }
        var wrongCount = new LinkedHashMap<>(args);
        wrongCount.put("partitionCount", "0");
        assertThrows(IllegalArgumentException.class,
                () -> PartitionedIncrementalJob.requireIsolated(ParameterTool.fromMap(wrongCount)));
    }


    @Test
    void restoresUnorderedLedgerWithoutReemittingAndRequiresEmptyPartitionSeal() throws Exception {
        var live = new PartitionedDay(RUN, 3);
        var output = new Capture<String>();
        Input later = input(1, 1, quote(2, "A", 1));
        Input first = input(0, 1, quote(1, "D", 1).put("event_time", DAY + "T10:31:00Z"));
        var prefix = List.of(input(1, 0, seed()), later, input(1, 2, quote(2, "A", 1)),
                input(0, 0, seed()), first, input(0, 2, seal(0, first)),
                input(0, 3, quote(999, "D", 2)), input(1, 4, quote(4, "B", 1)));
        // Use the same physical order for live and restored, including a pending sequence gap.
        for (Input item : prefix) live.accept(item, output);
        assertEquals(2, output.rows.size());
        assertEquals(1, PartitionedIncrementalJob.JSON.readTree(output.rows.get(0)).path("seq").intValue());
        assertEquals(2, PartitionedIncrementalJob.JSON.readTree(output.rows.get(1)).path("seq").intValue());
        assertEquals(1, live.late);
        assertEquals(1, live.duplicates);
        var restored = new PartitionedDay(RUN, 3);
        for (Input item : prefix) restored.accept(item, null);
        var reply = new Capture<String>();
        Input next = input(1, 5, quote(3, "A", 2));
        for (var item : List.of(next, input(1, 6, seal(1, later, prefix.get(7), next)), input(2, 0, seed()))) {
            live.accept(item, output);
            restored.accept(item, reply);
        }
        assertEquals(2, reply.rows.size());
        assertEquals(4, output.rows.size());
        var last = input(2, 1, seal(2));
        live.accept(last, output);
        restored.accept(last, reply);
        assertEquals(3, reply.rows.size());
        assertEquals(output.rows.get(4), reply.rows.get(2));
        JsonNode marker = PartitionedIncrementalJob.JSON.readTree(reply.rows.get(2));
        assertTrue(marker.get("complete").asBoolean());
        assertEquals(4, marker.get("accepted_quotes").asInt());
        assertEquals(1, marker.get("late").asInt());
        assertEquals(1, marker.get("duplicates").asInt());
        for (int i = 0; i < 2; i++) {
            JsonNode row = PartitionedIncrementalJob.JSON.readTree(reply.rows.get(i));
            assertEquals(i + 3, row.get("seq").asInt());
            assertEquals(i == 0 ? 5 : 4, row.get("offset").asInt());
            assertEquals(PartitionedIncrementalJob.JSON.readTree(output.rows.get(i + 2)).get("features"),
                    row.get("features"));
            if (i == 1) assertEquals(marker.get("features"), row.get("features"));
        }
        restored.accept(input(2, 2, seal(2)), reply);
        assertEquals(3, reply.rows.size());
        assertThrows(IllegalArgumentException.class,
                () -> restored.accept(input(2, 3, seal(2).put("count", 1)), reply));
    }

    @Test
    void validatesRealKafkaKeyPartitionClockAndRunBeforeWatermarks() throws Exception {
        var q = quote(1, "A", 1);
        assertThrows(IllegalArgumentException.class, () -> input(0, 1, q));
        assertThrows(IllegalArgumentException.class, () -> input(1, 1, q.toString(), "B"));
        assertThrows(IllegalArgumentException.class, () -> input(1, 1, q.deepCopy().put("run_id", "b".repeat(32))));
        assertThrows(IllegalArgumentException.class, () -> input(1, 1, q.deepCopy().put("offset", 77)));
        assertThrows(IllegalArgumentException.class, () -> input(1, 1, q.deepCopy().put("event_time", DAY.plusDays(1) + "T00:00:00Z")));
        assertThrows(IllegalArgumentException.class, () -> input(0, 2, seal(1)));
        assertThrows(IllegalArgumentException.class, () -> input(0, 2, seed()));
        assertThrows(IllegalArgumentException.class, () -> new PartitionedDay("b".repeat(32), 3)
                .accept(input(0, 0, seed()), null));
        assertThrows(IllegalArgumentException.class, () -> new PartitionedDay(RUN, 2)
                .accept(input(0, 0, seed()), null));
        var state = new PartitionedDay(RUN, 3);
        state.accept(input(0, 0, seed()), null);
        ObjectNode other = seed();
        ((ObjectNode) other.path("history").get(1).path("prices")).put("A", 11.0);
        assertThrows(IllegalArgumentException.class, () -> state.accept(input(1, 0, other), null));
    }

    @Test
    void rejectsGapsAtCompletionOversizedReorderingConflictsAndStaleRevisions() throws Exception {
        var missing = seeded();
        Input later = input(1, 3, quote(2, "A", 1));
        missing.accept(later, null);
        missing.accept(input(1, 5, seal(1, later)), null);
        missing.accept(input(0, 1, seal(0)), null);
        assertThrows(IllegalArgumentException.class, () -> missing.accept(input(2, 1, seal(2)), null));
        assertThrows(IllegalArgumentException.class, () -> seeded().accept(input(1, 1, quote(8194, "A", 1)), null));
        for (ObjectNode wrong : List.of(quote(1, "A", 2), quote(2, "A", 1), quote(2, "A", 2),
                seal(1), seal(1, later).put("last_offset", 1))) {
            var state = seeded();
            state.accept(input(1, 1, quote(1, "A", 2)), null);
            if (wrong.path("seq").asInt() == 1) wrong.put("value", 0.5);
            assertThrows(IllegalArgumentException.class, () -> state.accept(input(1, 2, wrong), null));
        }
    }

    @Test
    void digestCoversExactWireBytesAndSurvivesRebuildAfterFinalSeal() throws Exception {
        var quote = input(1, 1, "  " + quote(1, "A", 1) + " ", "A");
        var plain = input(1, 1, quote(1, "A", 1));
        var state = seeded();
        state.accept(quote, null);
        assertThrows(IllegalArgumentException.class, () -> state.accept(input(1, 2, seal(1, plain)), null));
        var restored = seeded();
        for (Input item : List.of(quote, input(1, 2, seal(1, quote)), input(0, 1, seal(0)), input(2, 1, seal(2)))) {
            restored.accept(item, null);
        }
        var reply = new Capture<String>();
        restored.accept(input(1, 3, seal(1, quote)), reply);
        restored.accept(input(1, 4, quote(2, "A", 2)), reply);
        assertEquals(1, restored.late);
        assertTrue(reply.rows.isEmpty());
    }
}
