package com.marketlens.flink;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.Pipeline;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Bounded, pipelined Redis visibility for the isolated FEATURE_VISIBLE benchmark. */
final class RedisFeatureSink implements Sink<String> {
    private final String run;
    private final String host;
    private final int port;
    private final int batchSize;

    RedisFeatureSink(String run, String host, int port, int batchSize) {
        this.run = run;
        this.host = host;
        this.port = port;
        this.batchSize = batchSize;
    }

    static String prefix(String run) {
        return "marketlens:feature-visible:" + run;
    }

    static String channel(String run) {
        return prefix(run) + ":events";
    }

    static String triggerChannel(String run) {
        return prefix(run) + ":state-triggers";
    }

    static String channelFor(String run, String payload) {
        return payload.contains("\"kind\":\"state_trigger\"") ? triggerChannel(run) : channel(run);
    }

    static String key(String run, String payload) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(payload.getBytes(StandardCharsets.UTF_8));
            return prefix(run) + ":" + HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    @Override
    public SinkWriter<String> createWriter(WriterInitContext context) {
        return new Writer(run, host, port, batchSize);
    }

    private static final class Writer implements SinkWriter<String> {
        private final ArrayBlockingQueue<String> queue = new ArrayBlockingQueue<>(4096);
        private final AtomicLong accepted = new AtomicLong();
        private final AtomicLong written = new AtomicLong();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final String run;
        private final String host;
        private final int port;
        private final int batchSize;
        private final Thread worker;
        private volatile boolean running = true;

        Writer(String run, String host, int port, int batchSize) {
            this.run = run;
            this.host = host;
            this.port = port;
            this.batchSize = batchSize;
            worker = new Thread(this::drain, "marketlens-redis-" + run);
            worker.setDaemon(true);
            worker.start();
        }

        @Override
        public void write(String payload, Context context) throws IOException, InterruptedException {
            checkFailure();
            queue.put(payload);
            accepted.incrementAndGet();
        }

        @Override
        public void flush(boolean endOfInput) throws IOException, InterruptedException {
            long target = accepted.get();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (written.get() < target) {
                checkFailure();
                if (System.nanoTime() >= deadline) throw new IOException("Redis flush timed out");
                Thread.sleep(1);
            }
            checkFailure();
        }

        private void checkFailure() throws IOException {
            Throwable error = failure.get();
            if (error != null) throw new IOException("Redis feature writer failed", error);
        }

        private void drain() {
            try (Jedis jedis = new Jedis(host, port, 5000)) {
                String password = System.getenv("MARKETLENS_REDIS_PASSWORD");
                if (password != null && !password.isEmpty()) jedis.auth(password);
                while (running || !queue.isEmpty()) {
                    String first = queue.poll(2, TimeUnit.MILLISECONDS);
                    if (first == null) continue;
                    ArrayList<String> batch = new ArrayList<>(batchSize);
                    batch.add(first);
                    queue.drainTo(batch, batchSize - 1);
                    Pipeline pipeline = jedis.pipelined();
                    for (String payload : batch) {
                        // Unique content keys make a recovered sink retry idempotent.
                        pipeline.setex(key(run, payload), 300, payload);
                        // Redis executes SET before PUBLISH on this same connection.
                        pipeline.publish(channelFor(run, payload), payload);
                    }
                    pipeline.sync();
                    written.addAndGet(batch.size());
                }
            } catch (Throwable error) {
                failure.compareAndSet(null, error);
            } finally {
                running = false;
            }
        }

        @Override
        public void close() throws Exception {
            IOException pending = null;
            try {
                flush(false);
            } catch (IOException error) {
                pending = error;
            }
            running = false;
            worker.join(TimeUnit.SECONDS.toMillis(30));
            if (worker.isAlive()) throw new IOException("Redis feature writer did not stop");
            if (pending != null) throw pending;
            checkFailure();
        }
    }
}
