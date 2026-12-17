package com.marketlens.flink;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;

/** Benchmark-only envelope. The production event and managed-state schema stay unchanged. */
public final class BenchmarkTransactionTrace extends MarketDayEvent {
    static void requireSingleTask(int downstream, int upstream) {
        if (downstream != 1 || upstream != 1) {
            throw new IllegalArgumentException("Forwarded run keys require unit parallelism");
        }
    }

    public long windowEmittedMs;
    public long watermarkMs;

    static BenchmarkTransactionTrace stamp(MarketDayEvent event, long watermark) {
        BenchmarkTransactionTrace row = new BenchmarkTransactionTrace();
        row.schemaVersion = event.schemaVersion;
        row.eventType = event.eventType;
        row.eventId = event.eventId;
        row.sessionId = event.sessionId;
        row.runId = event.runId;
        row.eventTime = event.eventTime;
        row.replayTime = event.replayTime;
        row.source = event.source;
        row.payload = event.payload;
        row.windowStart = event.windowStart;
        row.windowEnd = event.windowEnd;
        row.inputRecords = event.inputRecords;
        row.assetCount = event.assetCount;
        row.watermarkMs = watermark;
        row.windowEmittedMs = System.currentTimeMillis();
        return row;
    }

    /** A snapshot at this single-input operator separates consecutive Kafka sink transactions. */
    static final class Features extends RollingReplayFeatures implements CheckpointedFunction {
        private transient long previousSnapshot;

        @Override
        public void initializeState(FunctionInitializationContext context) {
            // The driver waits for the new job's first checkpoint, including after restore.
            previousSnapshot = -1L;
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            previousSnapshot = context.getCheckpointId();
        }

        @Override
        public String map(MarketDayEvent event) throws Exception {
            long startedAt = System.currentTimeMillis();
            long start = System.nanoTime();
            ObjectNode result = compute(event);
            long elapsed = System.nanoTime() - start;
            result.put("feature_end_ms", System.currentTimeMillis());
            result.put("feature_start_ms", startedAt);
            result.put("feature_ns", elapsed);
            result.put("previous_snapshot", previousSnapshot);
            return JSON.writeValueAsString(result);
        }
    }
}
