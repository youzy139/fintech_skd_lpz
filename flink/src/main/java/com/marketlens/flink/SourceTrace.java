package com.marketlens.flink;

import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.kafka.source.reader.KafkaRecordEmitter;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplitState;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static com.marketlens.flink.PreviewTrace.wallNs;

/** Isolated cold-start diagnostics. No change to Kafka payloads, Input POJOs or checkpoint state. */
public final class SourceTrace implements ConsumerInterceptor<byte[], byte[]> {
    static final Path DIRECTORY = Path.of("/tmp/marketlens-source-trace");
    static final int LIMIT = 8192;
    // Kafka calls onConsume on the thread inside consumer.poll(). Keep only that call's timestamp.
    private static final ThreadLocal<Long> POLL = new ThreadLocal<>();

    public static boolean enabled() {
        return "1".equals(System.getenv("MARKETLENS_SOURCE_TRACE"));
    }

    static Properties intercepted(Properties original) {
        var properties = new Properties();
        properties.putAll(original);
        if (properties.putIfAbsent(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG, SourceTrace.class.getName()) != null) {
            throw new IllegalArgumentException("Source trace requires its own isolated consumer");
        }
        return properties;
    }

    @Override
    public ConsumerRecords<byte[], byte[]> onConsume(ConsumerRecords<byte[], byte[]> records) {
        POLL.set(wallNs());
        return records;
    }

    @Override public void configure(Map<String, ?> config) {}
    @Override public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {}
    @Override public void close() { POLL.remove(); }

    static void clearPoll() { POLL.remove(); }

    /** Single-mailbox writes to a bounded array. Defer CSV formatting and I/O until close. */
    public static final class Reader<T> extends KafkaRecordEmitter<T> implements AutoCloseable {
        private final BufferedWriter output;
        private final String prefix;
        private final long[] rows = new long[LIMIT * 6];
        private int size;
        private long poll, fetch;
        private boolean closed;
        private volatile boolean full;

        public Reader(KafkaRecordDeserializationSchema<T> decoder, String run, int reader) throws IOException {
            this(decoder, run, reader, DIRECTORY);
        }

        Reader(KafkaRecordDeserializationSchema<T> decoder, String run, int reader, Path directory) throws IOException {
            super(decoder);
            prefix = run + "," + reader + ",";
            output = PreviewTrace.create(directory, "source", run,
                    "run_id,reader,input_partition,input_offset,poll_wall_ns,fetch_wall_ns,reader_start_wall_ns,reader_end_wall_ns");
        }

        // KafkaPartitionSplitReader 5.0.0-2.2 performs one poll per fetch. The two wall clocks
        // bracket poll return; fetch includes the connector's position checks. Snapshot both
        // before enqueue. The mailbox can receive this batch after several later polls.
        RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> fetched(
                RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> batch) {
            long returned = wallNs();
            if (full) return batch;
            Long intercepted = POLL.get();
            return new RecordsWithSplitIds<>() {
                @Override public String nextSplit() { return batch.nextSplit(); }
                @Override public Set<String> finishedSplits() { return batch.finishedSplits(); }
                @Override public void recycle() { batch.recycle(); }

                @Override
                public ConsumerRecord<byte[], byte[]> nextRecordFromSplit() {
                    var record = batch.nextRecordFromSplit();
                    // The mailbox reads the record and immediately invokes emitRecord below.
                    poll = intercepted == null ? 0 : intercepted;
                    fetch = returned;
                    return record;
                }
            };
        }

        @Override
        public void emitRecord(ConsumerRecord<byte[], byte[]> record, SourceOutput<T> out,
                               KafkaPartitionSplitState state) throws Exception {
            if (size == rows.length) {
                super.emitRecord(record, out, state);
                return;
            }
            long start = wallNs();
            super.emitRecord(record, out, state);
            // Deserialization, downstream collect, and advancing the split offset have all returned.
            long end = wallNs();
            rows[size++] = record.partition();
            rows[size++] = record.offset();
            rows[size++] = poll;
            rows[size++] = fetch;
            rows[size++] = start;
            rows[size++] = end;
            if (size == rows.length) full = true;
        }

        @Override
        public void close() throws IOException {
            if (closed) return;
            closed = true;
            try (output) {
                for (int i = 0; i < size; i += 6) {
                    output.write(prefix + rows[i] + "," + rows[i+1] + "," + rows[i+2] + ","
                            + rows[i+3] + "," + rows[i+4] + "," + rows[i+5] + "\n");
                }
            }
        }
    }

    /** Only newly accepted quotes get live timings. A restored pending prefix has no arrival here. */
    static final class Operator extends PreviewTrace.Completion implements AutoCloseable {
        private final String run;
        private final BufferedWriter output;
        private final long[] rows = new long[LIMIT * 6];
        private boolean closed;

        Operator(Path directory, String run) throws IOException {
            this.run = run;
            output = PreviewTrace.create(directory, "operator", run,
                    "run_id,seq,input_partition,input_offset,operator_wall_ns,expected_seq,ordered_wall_ns,t1_wall_ns");
        }

        void arrival(long seq, int partition, long offset, long entered, long expected) {
            int i = ((int) seq - 1) * 6;
            rows[i] = partition;
            rows[i+1] = offset;
            rows[i+2] = entered;
            rows[i+3] = expected;
        }

        void ordered(long seq) { rows[((int) seq - 1) * 6 + 4] = wallNs(); }
        void completed(long seq, long t1Wall) { rows[((int) seq - 1) * 6 + 5] = t1Wall; }

        @Override
        public void close() throws IOException {
            if (closed) return;
            closed = true;
            try (output) {
                for (int i = 0; i < rows.length; i += 6) {
                    if (rows[i+2] == 0) continue;
                    output.write(run + "," + (i / 6 + 1) + "," + rows[i] + "," + rows[i+1] + ","
                            + rows[i+2] + "," + rows[i+3] + "," + rows[i+4] + "," + rows[i+5] + "\n");
                }
            }
        }
    }
}
