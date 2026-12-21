package com.marketlens.flink;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class PreviewTraceTest {
    private static final String RUN = "c".repeat(32);
    private static final String TOPIC = "marketlens.rt." + RUN + ".inc-partitioned-preview";

    @TempDir Path directory;

    private PreviewTrace open() {
        PreviewTrace trace = new PreviewTrace(directory);
        trace.configure(Map.of(PreviewTrace.RUN_CONFIG, RUN));
        return trace;
    }

    private static ProducerRecord<byte[], byte[]> record(long seq) {
        return new ProducerRecord<>(TOPIC, ("{\"other\":[1],\"seq\":" + seq + "}").getBytes(UTF_8));
    }

    private static RecordMetadata metadata(int partition, long offset) {
        return new RecordMetadata(new TopicPartition(TOPIC, partition), offset, 0, -1L, 0, 0);
    }

    private List<String> rows() throws Exception {
        try (var paths = Files.list(directory)) {
            return Files.readAllLines(paths.findFirst().orElseThrow());
        }
    }

    @Test
    void pairsByIdentityWithoutChangingWireEvenIfAckOrderDiffers() throws Exception {
        long start = System.nanoTime();
        try (var trace = open()) {
            var first = record(20);
            var bytes = first.value().clone();
            var second = record(21);
            assertSame(first, trace.onSend(first));
            assertSame(second, trace.onSend(second));
            assertArrayEquals(bytes, first.value());
            assertEquals(0, first.headers().toArray().length);
            trace.onAcknowledgement(metadata(0, 31), null, second.headers());
            trace.onAcknowledgement(metadata(0, 30), null, first.headers());
            var marker = trace.onSend(new ProducerRecord<>(TOPIC, "{\"kind\":\"final\"}".getBytes(UTF_8)));
            trace.onAcknowledgement(metadata(0, 32), null, marker.headers());
        }
        long end = System.nanoTime();
        var result = rows();
        assertEquals(3, result.size());
        assertEquals("run_id,seq,partition,offset,t2_ns,t3_ns,t2_wall_ns,t3_wall_ns,error", result.get(0));
        assertTrue(result.get(1).startsWith(RUN + ",21,0,31,"));
        assertTrue(result.get(2).startsWith(RUN + ",20,0,30,"));
        for (String line : result.subList(1, 3)) {
            String[] fields = line.split(",", -1);
            long t2 = Long.parseLong(fields[4]), t3 = Long.parseLong(fields[5]);
            assertTrue(start <= t2 && t2 <= t3 && t3 <= end);
            assertTrue(Long.parseLong(fields[6]) > 0 && Long.parseLong(fields[7]) > 0);
            assertEquals("", fields[8]);
        }
    }

    @Test
    void missingOrFailedCallbacksCannotShiftOrInventAcks() throws Exception {
        try (var trace = open()) {
            trace.onSend(record(1));
            var b = trace.onSend(record(2));
            var c = trace.onSend(record(3));
            var d = trace.onSend(record(4));
            trace.onAcknowledgement(metadata(0, 10), null, new RecordHeaders());
            trace.onAcknowledgement(null, new IllegalStateException(), b.headers());
            trace.onAcknowledgement(metadata(1, 12), null, c.headers());
            trace.onAcknowledgement(metadata(0, 13), null, d.headers());
        }
        var result = rows();
        assertEquals(6, result.size());
        assertTrue(result.get(1).endsWith(",unmatched"));
        assertTrue(result.get(2).endsWith(",failed"));
        assertTrue(result.get(3).endsWith(",invalid"));
        assertTrue(result.get(4).startsWith(RUN + ",4,0,13,"));
        assertTrue(result.get(5).endsWith(",unacknowledged"));
        assertTrue(result.get(5).startsWith(RUN + ",1,-1,-1,"));
    }

    @Test
    void producersNeverOverwriteTracesOrAcceptPathComponents() throws Exception {
        try (var trace = new PreviewTrace(directory)) {
            assertThrows(IllegalArgumentException.class,
                    () -> trace.configure(Map.of(PreviewTrace.RUN_CONFIG, "../not-a-run")));
        }
        open().close();
        open().close();
        try (var paths = Files.list(directory)) {
            assertEquals(2, paths.count());
        }
    }
}
