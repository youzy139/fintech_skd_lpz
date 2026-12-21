package com.marketlens.flink;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.UUID;

/** Passive timing for one isolated, single-partition preview producer. No payload/header changes. */
public final class PreviewTrace implements ProducerInterceptor<byte[], byte[]> {
    static final Path DIRECTORY = Path.of("/tmp/marketlens-preview-trace");
    static final String RUN_CONFIG = "marketlens.preview.trace.run";

    static long wallNs() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    static BufferedWriter create(Path directory, String kind, String run, String header)
            throws IOException {
        if (!run.matches("[a-f0-9]{32}")) throw new IllegalArgumentException("Invalid trace run");
        Files.createDirectories(directory);
        Path path = directory.resolve(kind + "-" + run + "-" + UUID.randomUUID() + ".csv");
        BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.US_ASCII, StandardOpenOption.CREATE_NEW);
        writer.write(header + "\n");
        return writer;
    }

    /** Shared t1 for the two independent probes, never part of the managed ledger. */
    static class Completion {
        long t1, wall;

        void mark(long completed) {
            t1 = completed;
            wall = wallNs();
        }
    }

    /** Only the live operator owns this writer. */
    static final class Ready extends Completion implements AutoCloseable {
        private final BufferedWriter output;
        private final String run;

        Ready(Path directory, String run) throws IOException {
            this.run = run;
            output = create(directory, "ready", run, "run_id,seq,input_partition,input_offset,t1_ns,t1_wall_ns");
        }

        void write(long seq, int partition, long offset) throws IOException {
            output.write(run + "," + seq + "," + partition + "," + offset + "," + t1 + "," + wall + "\n");
        }

        @Override
        public void close() throws IOException { output.close(); }
    }

    private record Send(long seq, long t2, long wall) {}

    // Kafka 4.2 passes the original Headers instance to the callback. Equal empty headers
    // must remain distinguishable. A copied header must never shift subsequent associations.
    private final IdentityHashMap<Headers, Send> pending = new IdentityHashMap<>();
    private final Path directory;
    private String run, topic;
    private BufferedWriter output;

    public PreviewTrace() { this(DIRECTORY); }

    PreviewTrace(Path directory) { this.directory = directory; }

    @Override
    public void configure(Map<String, ?> configs) {
        run = String.valueOf(configs.get(RUN_CONFIG));
        topic = "marketlens.rt." + run + ".inc-partitioned-preview";
        try {
            output = create(directory, "ack", run,
                    "run_id,seq,partition,offset,t2_ns,t3_ns,t2_wall_ns,t3_wall_ns,error");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static long sequence(byte[] value) throws IOException {
        try (JsonParser p = PartitionedIncrementalJob.JSON.createParser(value)) {
            if (p.nextToken() != JsonToken.START_OBJECT) return -1;
            while (p.nextToken() == JsonToken.FIELD_NAME) {
                String key = p.currentName();
                p.nextToken();
                if ("seq".equals(key)) return p.getLongValue();
                if ("kind".equals(key) && "final".equals(p.getText())) return 0;
                p.skipChildren();
            }
            return -1;
        }
    }

    @Override
    public ProducerRecord<byte[], byte[]> onSend(ProducerRecord<byte[], byte[]> record) {
        long t2 = System.nanoTime(), wall = wallNs();
        long seq;
        try {
            seq = topic.equals(record.topic()) ? sequence(record.value()) : -1;
        } catch (IOException | RuntimeException e) {
            seq = -1;
        }
        Send send = new Send(seq, t2, wall);
        synchronized (pending) {
            if (pending.size() >= 8192 || pending.containsKey(record.headers())) {
                write(send, -1, -1, 0, 0, "untracked");
            } else {
                pending.put(record.headers(), send);
            }
        }
        return record;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception failure, Headers headers) {
        long t3 = System.nanoTime(), wall = wallNs();
        Send send;
        synchronized (pending) {
            send = pending.remove(headers);
        }
        int partition = metadata == null ? -1 : metadata.partition();
        long offset = metadata == null ? -1 : metadata.offset();
        String error = "";
        if (send == null) {
            send = new Send(-1, 0, 0);
            error = "unmatched";
        } else if (failure != null) {
            error = "failed";
        } else if (send.seq < 0 || partition != 0 || offset < 0 || !topic.equals(metadata.topic())) {
            error = "invalid";
        } else if (send.seq == 0) {
            return; // Final marker, no quote.
        }
        write(send, partition, offset, t3, wall, error);
    }

    private void write(Send send, int partition, long offset, long t3, long wall, String error) {
        try {
            output.write(run + "," + send.seq + "," + partition + "," + offset + "," + send.t2 + ","
                    + t3 + "," + send.wall + "," + wall + "," + error + "\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() {
        if (output == null) return;
        synchronized (pending) {
            try (BufferedWriter writer = output) {
                for (Send send : pending.values()) write(send, -1, -1, 0, 0, "unacknowledged");
                pending.clear();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
