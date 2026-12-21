package com.marketlens.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.common.TopicPartition;

import java.util.Set;

/** Kafka to incremental features to readable Redis, without model or durable business delivery. */
public final class FeatureVisibleJob {
    static final String SESSION = "rt-feature-visible-v1";

    private FeatureVisibleJob() {}

    static void requireIsolated(ParameterTool params) {
        String run = params.getRequired("runId");
        int port = params.getInt("redisPort", 0);
        int batch = params.getInt("redisBatch", 0);
        if (!run.matches("[a-f0-9]{32}") || !SESSION.equals(params.getRequired("sessionId"))
                || !params.getRequired("inputTopic").equals("marketlens.rt." + run + ".feature-in")
                || !params.getRequired("groupId").equals("marketlens-flink-" + run)
                || params.getLong("checkpointInterval", 0) != 5000
                || params.getRequired("redisHost").isBlank() || port < 1 || port > 65535
                || batch < 1 || batch > 1024) {
            throw new IllegalArgumentException("Expected isolated FEATURE_VISIBLE benchmark");
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        requireIsolated(params);
        String run = params.getRequired("runId");
        Configuration configuration = new Configuration();
        configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        configuration.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, params.getRequired("checkpointDir"));
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.configure(configuration);
        env.setParallelism(1);
        env.setBufferTimeout(1);
        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(params.getRequired("bootstrapServers"))
                .setPartitions(Set.of(new TopicPartition(params.getRequired("inputTopic"), 0)))
                .setGroupId(params.getRequired("groupId"))
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("enable.auto.commit", "false")
                .setProperty("fetch.max.wait.ms", "5")
                .build();
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "FEATURE_VISIBLE Kafka input")
                .uid("feature-visible-input-v1")
                .flatMap(new Cursor(run)).uid("feature-visible-cursor-v1")
                .sinkTo(new RedisFeatureSink(run, params.getRequired("redisHost"),
                        params.getInt("redisPort"), params.getInt("redisBatch")))
                .uid("feature-visible-redis-v1");
        env.execute("MarketLens FEATURE_VISIBLE " + run);
    }

    /** Only the current algorithm cursor is checkpointed; the raw input ledger is not accumulated. */
    static final class Cursor extends RichFlatMapFunction<String, String> implements CheckpointedFunction {
        private final String run;
        private transient ListState<BenchmarkIncrementalJob.Day> state;
        private transient BenchmarkIncrementalJob.Day day;

        Cursor(String run) {
            this.run = run;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            state = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("feature-visible-day-v1", BenchmarkIncrementalJob.Day.class));
            if (context.isRestored()) {
                var snapshots = state.get().iterator();
                if (!snapshots.hasNext()) throw new IllegalStateException("Missing feature cursor");
                day = snapshots.next();
                if (snapshots.hasNext()) throw new IllegalStateException("Duplicate feature cursor");
            } else {
                day = new BenchmarkIncrementalJob.Day(run, false, true);
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            state.clear();
            state.add(day);
        }

        @Override
        public void flatMap(String raw, Collector<String> out) throws Exception {
            day = prepareSeed(day, raw, run);
            String result = day.accept(raw, true);
            if (result != null) out.collect(result);
        }
    }

    /** Decide once per seed whether this is the same day or a new, strictly later day. */
    static BenchmarkIncrementalJob.Day prepareSeed(BenchmarkIncrementalJob.Day day, String raw, String run) throws java.io.IOException {
        if (day == null) day = new BenchmarkIncrementalJob.Day(run, false, true);
        if (!raw.contains("\"kind\":\"seed\"")) return day;
        com.fasterxml.jackson.databind.JsonNode header = BenchmarkIncrementalJob.JSON.readTree(raw);
        String incoming = header.path("day").textValue();
        if (incoming == null) throw new IllegalArgumentException("Missing seed day");
        String current = day.currentDay();
        if (current != null && !incoming.equals(current)) {
            if (incoming.compareTo(current) <= 0) {
                throw new IllegalArgumentException("Seed days must advance");
            }
            return new BenchmarkIncrementalJob.Day(run, false, true);
        }
        return day;
    }
}
