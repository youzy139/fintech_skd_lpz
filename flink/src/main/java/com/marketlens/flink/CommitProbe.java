package com.marketlens.flink;

import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics;
import org.apache.flink.connector.kafka.source.reader.KafkaPartitionSplitReader;
import org.apache.flink.connector.kafka.source.reader.fetcher.KafkaSourceFetcherManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;

/** One manager per benchmark source subtask. Never commit from the mailbox thread. */
public final class CommitProbe extends KafkaSourceFetcherManager {
    private static final Logger LOG = LoggerFactory.getLogger(CommitProbe.class);
    private final String reader;
    private final boolean wake;
    private long checkpoint;

    public CommitProbe(FutureCompletingBlockingQueue<RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>>> queue,
                       Properties props, SourceReaderContext context, KafkaSourceReaderMetrics metrics,
                       String run, boolean wake, SourceTrace.Reader<?> trace) {
        super(queue, () -> new Reader(props, context, metrics, trace), ignored -> {});
        this.reader = run + "/" + context.getIndexOfSubtask();
        this.wake = wake;
    }

    public void checkpoint(long id) {
        checkpoint = id;
    }

    @Override
    public void commitOffsets(Map<TopicPartition, OffsetAndMetadata> offsets, OffsetCommitCallback callback) {
        if (offsets.isEmpty()) return;
        String vector = offsets.entrySet().stream()
                .map(e -> e.getKey().partition() + ":" + e.getValue().offset()).sorted()
                .collect(Collectors.joining(","));
        var ticket = new Ticket(reader + "/" + checkpoint, vector, callback);
        var fetcher = fetchers.get(0); // Same selection as KafkaSourceFetcherManager 5.0.0-2.2.
        ticket.enqueue = System.nanoTime();
        super.commitOffsets(offsets, ticket);
        // A newly created fetcher starts with the commit task already queued.
        if (wake && fetcher != null) ((Reader) fetcher.getSplitReader()).gate.queued(ticket);
    }

    static final class Ticket implements OffsetCommitCallback {
        final String id;
        final String vector;
        final OffsetCommitCallback delegate;
        long enqueue;
        long submitted;
        boolean signalled;

        Ticket(String id, String vector, OffsetCommitCallback delegate) {
            this.id = id;
            this.vector = vector;
            this.delegate = delegate;
        }

        @Override
        public void onComplete(Map<TopicPartition, OffsetAndMetadata> offsets, Exception error) {
            long callback = System.nanoTime();
            Instant at = Instant.now();
            try {
                delegate.onComplete(offsets, error);
            } finally {
                LOG.info("ML_COMMIT callback {} {} {} {} {}", id, vector, callback - submitted, at,
                        error == null ? "ok" : error.getClass().getSimpleName());
            }
        }
    }

    // Only guard the transitions. Neither poll, enqueue nor commit runs under this lock.
    static final class Gate {
        private final Runnable wakeUp;
        private boolean fetching;
        private Ticket pending;
        private long exit;

        Gate(Runnable wakeUp) { this.wakeUp = wakeUp; }

        synchronized void queued(Ticket ticket) {
            if (ticket.submitted != 0) return;
            pending = ticket;
            if (fetching) signal();
        }

        synchronized void entering() {
            fetching = true;
            // SplitFetcher may have selected FetchTask just before enqueue.
            if (pending != null) signal();
        }

        private void signal() {
            pending.signalled = true;
            wakeUp.run();
        }

        synchronized void returned() {
            exit = System.nanoTime();
            fetching = false;
        }

        synchronized long starting(Ticket ticket) {
            if (pending == ticket) pending = null;
            ticket.submitted = System.nanoTime();
            return exit;
        }
    }

    private static final class Reader extends KafkaPartitionSplitReader {
        final Gate gate = new Gate(this::wakeUp);
        private final SourceTrace.Reader<?> trace;

        Reader(Properties props, SourceReaderContext context, KafkaSourceReaderMetrics metrics,
               SourceTrace.Reader<?> trace) {
            super(trace == null ? props : SourceTrace.intercepted(props), context, metrics);
            this.trace = trace;
        }

        @Override
        public RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> fetch() throws IOException {
            gate.entering();
            try {
                // The connector handles Kafka's WakeupException and retains records that won the race.
                var batch = super.fetch();
                return trace == null ? batch : trace.fetched(batch);
            } finally {
                gate.returned();
                if (trace != null) SourceTrace.clearPoll();
            }
        }

        @Override
        public void notifyCheckpointComplete(Map<TopicPartition, OffsetAndMetadata> offsets,
                                             OffsetCommitCallback callback) {
            Ticket ticket = (Ticket) callback;
            long exit = gate.starting(ticket);
            try {
                super.notifyCheckpointComplete(offsets, callback);
            } finally {
                // An exit before enqueue means no concurrent fetch. Do not invent a zero-duration poll.
                LOG.info("ML_COMMIT request {} {} {} {} {} {}", ticket.id, ticket.vector,
                        ticket.enqueue, exit, ticket.submitted, ticket.signalled);
            }
        }
    }
}
