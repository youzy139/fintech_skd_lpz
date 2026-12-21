package com.marketlens.flink;

import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordsBySplits;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplitState;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class SourceTraceTest {
    private static final String RUN = "a".repeat(32);
    private static final TopicPartition PART = new TopicPartition("marketlens.rt." + RUN + ".inc-partitioned-in", 3);
    private static final KafkaPartitionSplit SPLIT = new KafkaPartitionSplit(PART, 0);
    private static final KafkaRecordDeserializationSchema<Long> DECODER = new KafkaRecordDeserializationSchema<>() {
        public TypeInformation<Long> getProducedType() { return TypeInformation.of(Long.class); }
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Long> out) throws IOException {
            if (record.value() == null) throw new IOException("missing bytes");
            out.collect(record.offset());
        }
    };
    private final KafkaPartitionSplitState state = new KafkaPartitionSplitState(SPLIT);
    private final List<Long> offsets = new ArrayList<>();
    private final SourceOutput<Long> out = new SourceOutput<>() {
        public void collect(Long value) { offsets.add(value); }
        public void collect(Long value, long ts) { offsets.add(value); }
        public void emitWatermark(Watermark watermark) { fail(); }
        public void markIdle() { fail(); }
        public void markActive() { fail(); }
    };

    @TempDir Path directory;

    private List<String> lines() throws IOException {
        try (var files = Files.list(directory)) {
            return Files.readAllLines(files.findFirst().orElseThrow());
        }
    }

    @Test
    void callbackBelongsToItsFetchedBatchAndAdvancesOnlyOnEmit() throws Exception {
        var a = new ConsumerRecord<byte[], byte[]>(PART.topic(), 3, 0, null, new byte[]{1});
        var b = new ConsumerRecord<byte[], byte[]>(PART.topic(), 3, 5, null, new byte[]{2});
        try (var reader = new SourceTrace.Reader<>(DECODER, RUN, 1, directory);
             var interceptor = new SourceTrace()) {
            var first = new RecordsBySplits.Builder<ConsumerRecord<byte[], byte[]>>();
            first.add(SPLIT, a);
            first.addFinishedSplit(SPLIT.splitId());
            var records = new ConsumerRecords<>(Map.of(PART, List.of(a)), Map.of());
            assertSame(records, interceptor.onConsume(records));
            var fetched = reader.fetched(first.build());
            SourceTrace.clearPoll();
            long edge = PreviewTrace.wallNs();
            // A second fetch before the first mailbox turn must not overwrite the first stamp.
            var second = new RecordsBySplits.Builder<ConsumerRecord<byte[], byte[]>>();
            second.add(SPLIT, b);
            interceptor.onConsume(new ConsumerRecords<>(Map.of(PART, List.of(b)), Map.of()));
            var later = reader.fetched(second.build());
            SourceTrace.clearPoll();
            assertEquals(0L, state.getCurrentOffset());
            assertEquals(SPLIT.splitId(), fetched.nextSplit());
            assertSame(a, fetched.nextRecordFromSplit());
            reader.emitRecord(a, out, state);
            assertEquals(1L, state.getCurrentOffset());
            assertNull(fetched.nextRecordFromSplit());
            assertNull(fetched.nextSplit());
            assertEquals(Set.of(SPLIT.splitId()), fetched.finishedSplits());
            fetched.recycle();
            assertEquals(SPLIT.splitId(), later.nextSplit());
            assertSame(b, later.nextRecordFromSplit());
            reader.emitRecord(b, out, state);
            assertEquals(6L, state.getCurrentOffset());
            assertEquals(List.of(0L, 5L), offsets);
            reader.close();
            var lines = lines();
            assertEquals(3, lines.size());
            assertTrue(lines.get(1).startsWith(RUN + ",1,3,0,"));
            assertTrue(lines.get(2).startsWith(RUN + ",1,3,5,"));
            assertTrue(Long.parseLong(lines.get(1).split(",")[5]) <= edge);
            assertTrue(Long.parseLong(lines.get(2).split(",")[4]) >= edge);
            for (String row : lines.subList(1, 3)) {
                var columns = row.split(",");
                assertEquals(8, columns.length);
                long previous = 1;
                for (int i = 4; i < columns.length; i++) {
                    long current = Long.parseLong(columns[i]);
                    assertTrue(current >= previous);
                    previous = current;
                }
            }
        }
    }

    @Test
    void traceCannotBypassFailuresOrCapEventCounts() throws Exception {
        try (var reader = new SourceTrace.Reader<>(DECODER, RUN, 0, directory)) {
            var invalid = new ConsumerRecord<byte[], byte[]>(PART.topic(), 3, 0, null, null);
            assertThrows(IOException.class, () -> reader.emitRecord(invalid, out, state));
            assertEquals(0L, state.getCurrentOffset());
            for (int i = 0; i < SourceTrace.LIMIT + 1; i++) {
                reader.emitRecord(new ConsumerRecord<>(PART.topic(), 3, i, null, new byte[0]), out, state);
            }
        }
        assertEquals(SourceTrace.LIMIT + 1, offsets.size());
        assertEquals(SourceTrace.LIMIT + 1, state.getCurrentOffset());
        var lines = lines();
        assertEquals(SourceTrace.LIMIT + 1, lines.size());
        assertTrue(lines.get(1).startsWith(RUN + ",0,3,0,0,0,")); // no invented poll timestamp
    }

    @Test
    void diagnosticConfigurationDoesNotMutateSourceProperties() {
        var props = new Properties();
        props.setProperty("enable.auto.commit", "false");
        var config = SourceTrace.intercepted(props);
        assertEquals("false", config.getProperty("enable.auto.commit"));
        assertEquals(SourceTrace.class.getName(), config.getProperty(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG));
        assertFalse(props.containsKey(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG));
        assertThrows(IllegalArgumentException.class, () -> SourceTrace.intercepted(config));
    }
}
