package com.marketlens.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamUtils;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;

import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;

public class DailyWindowJob {
    private static final ObjectMapper MAPPER = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        boolean transactionVisibility = params.getBoolean("benchmarkTransactionVisibility", false);
        if (params.getBoolean("benchmarkComputeAhead", false)
                && (!transactionVisibility || !params.getBoolean("benchmarkChainWindows", false))) {
            throw new IllegalArgumentException("Compute ahead requires the chained transaction visibility benchmark");
        }
        if (params.getBoolean("benchmarkChainWindows", false) && !transactionVisibility) {
            throw new IllegalArgumentException("Forwarded windows require the isolated transaction benchmark");
        }
        if (transactionVisibility && (!params.has("benchmarkSecondRun") || params.has("benchmarkTickParallelism"))) {
            throw new IllegalArgumentException("Transaction visibility telemetry requires two isolated resident runs");
        }
        if (params.has("benchmarkTickParallelism")) {
            BenchmarkAssetTickJob.execute(params);
            return;
        }
        String brokers = params.get("bootstrapServers", "127.0.0.1:9092");
        String inputTopic = params.get("inputTopic", "marketlens.replay.days.v1");
        String outputTopic = params.get("outputTopic", "marketlens.features.days.v1");
        String lateTopic = params.get("lateTopic", "marketlens.replay.late.v1");
        String sessionId = params.getRequired("sessionId");
        String runId = params.getRequired("runId");
        String groupId = params.get("groupId", "marketlens-flink-" + runId);
        long checkpointInterval = params.getLong("checkpointInterval", 5000L);
        long dedupCacheEntries = params.getLong("dedupCacheEntries", 10000L);
        String checkpointDir = params.get("checkpointDir", "file:///" + System.getProperty("user.dir").replace("\\", "/") + "/server/data/flink/checkpoints");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(checkpointInterval, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000L);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        Configuration configuration = new Configuration();
        configuration.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        configuration.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
        env.configure(configuration);

        if (params.has("benchmarkSecondRun")) {
            String second = params.getRequired("benchmarkSecondRun");
            validateResident(sessionId, runId, second, inputTopic, outputTopic, lateTopic, groupId);
            if (checkpointInterval != 5000L || !params.getBoolean("replayRolling", false)
                    || !params.getBoolean("replayFeatureShadow", false)
                    || params.has("benchmarkFeatures") || params.has("benchmarkFullFeatures")) {
                throw new IllegalArgumentException("Resident benchmark requires rolling replay with 5000 ms checkpoints");
            }
            // Each branch must own its watermark generator, upstream of the
            // day window. Keying a shared, timestamped stream is insufficient.
            String prefix = "marketlens.resident." + second + ".";
            attach(env, params, brokers, sessionId, second, prefix + "in", prefix + "out", prefix + "late",
                    "marketlens-flink-" + second, dedupCacheEntries, "second-", transactionVisibility);
        }
        attach(env, params, brokers, sessionId, runId, inputTopic, outputTopic, lateTopic, groupId,
                dedupCacheEntries, "", transactionVisibility);
        env.execute("MarketLens event-time daily windows " + sessionId + "/" + runId);
    }

    static void validateResident(String session, String first, String second, String input, String output,
                                 String late, String group) {
        String prefix = "marketlens.resident." + first + ".";
        if (!"rt-resident-v1".equals(session) || !first.matches("[a-f0-9]{32}") || !second.matches("[a-f0-9]{32}")
                || first.equals(second) || !input.equals(prefix + "in") || !output.equals(prefix + "out")
                || !late.equals(prefix + "late") || !group.equals("marketlens-flink-" + first)) {
            throw new IllegalArgumentException("Expected two distinct isolated resident benchmark runs");
        }
    }

    private static void attach(StreamExecutionEnvironment env, ParameterTool params, String brokers,
                               String sessionId, String runId, String inputTopic, String outputTopic,
                               String lateTopic, String groupId, long dedupCacheEntries, String uid,
                               boolean transactionVisibility) {
        KafkaSource<MarketDayEvent> source = KafkaSource.<MarketDayEvent>builder()
                .setBootstrapServers(brokers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new MarketDayEventDeserializer())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("enable.auto.commit", "false")
                .build();

        WatermarkStrategy<MarketDayEvent> watermarks = WatermarkStrategy
                .<MarketDayEvent>forBoundedOutOfOrderness(Duration.ofDays(2))
                .withTimestampAssigner((SerializableTimestampAssigner<MarketDayEvent>) (event, timestamp) -> {
                    Instant eventTime = Instant.parse(event.eventTime + "T00:00:00Z");
                    return ("market.replay.control.v1".equals(event.eventType)
                            ? eventTime.plus(Duration.ofDays(3))
                            : eventTime).toEpochMilli();
                })
                .withIdleness(Duration.ofSeconds(30));

        OutputTag<MarketDayEvent> lateEvents = new OutputTag<>("late-market-days") {};
        SingleOutputStreamOperator<MarketDayEvent> windows = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Market day Kafka source").uid(uid + "market-day-source")
                .filter(event -> sessionId.equals(event.sessionId) && runId.equals(event.runId)).uid(uid + "current-run-only")
                .assignTimestampsAndWatermarks(watermarks).uid(uid + "run-event-time")
                .filter(event -> "market.replay.day.v1".equals(event.eventType)).uid(uid + "market-day-only")
                .keyBy(event -> event.sessionId + "|" + event.runId + "|" + event.eventTime)
                .window(TumblingEventTimeWindows.of(Duration.ofDays(1)))
                .allowedLateness(Duration.ofDays(2))
                .sideOutputLateData(lateEvents)
                .process(new DailyDedupWindow(dedupCacheEntries, transactionVisibility)).uid(uid + "daily-dedup-window");

        DataStream<String> output;
        boolean fullFeatures = params.getBoolean("benchmarkFullFeatures", false);
        if (fullFeatures || params.getBoolean("benchmarkFeatures", false)) {
            BenchmarkCloseFeatures.requireIsolated(sessionId, runId, inputTopic, outputTopic, lateTopic);
            output = windows.keyBy(event -> event.runId)
                    .map(new BenchmarkCloseFeatures(fullFeatures))
                    .uid(fullFeatures ? "rt-full-close-features-v1" : "rt-close-features-v1");
        } else if (params.getBoolean("replayFeatureShadow", false) && params.getBoolean("replayRolling", false)) {
            KeyedStream<MarketDayEvent, String> byRun;
            if (transactionVisibility && params.getBoolean("benchmarkChainWindows", false)) {
                // With a single task every run key already resides on the correct subtask.
                BenchmarkTransactionTrace.requireSingleTask(env.getParallelism(), windows.getParallelism());
                byRun = DataStreamUtils.reinterpretAsKeyedStream(windows, event -> event.runId,
                        TypeInformation.of(String.class));
            } else {
                byRun = windows.keyBy(event -> event.runId);
            }
            output = byRun
                    .map(transactionVisibility ? new BenchmarkTransactionTrace.Features() : new RollingReplayFeatures())
                    .uid(uid + "replay-close-history-v1");
        } else if (params.getBoolean("replayFeatureShadow", false)) {
            output = windows.map(new ReplayFeatureShadow()).uid(uid + "window-json");
        } else {
            output = windows.map(new JsonMapper()).uid(uid + "window-json");
        }
        output.sinkTo(kafkaSink(brokers, outputTopic, "marketlens-day-window-v1-" + runId + "-")).uid(uid + "window-sink");
        if (params.getBoolean("benchmarkComputeAhead", false)) {
            // Fork the exact same serialized event. Only the original transactional sink is authoritative.
            output.sinkTo(KafkaSink.<String>builder()
                    .setBootstrapServers(brokers)
                    .setRecordSerializer(daySerializer("marketlens.resident." + runId + ".candidate"))
                    .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.AT_LEAST_ONCE)
                    .setProperty("enable.idempotence", "true")
                    .setProperty("acks", "all")
                    .build()).uid(uid + "benchmark-window-candidate-v1");
        }
        windows.getSideOutput(lateEvents)
                .map(new JsonMapper()).uid(uid + "late-json")
                .sinkTo(kafkaSink(brokers, lateTopic, "marketlens-late-window-v1-" + runId + "-")).uid(uid + "late-sink");

    }

    static KafkaRecordSerializationSchema<String> daySerializer(String topic) {
        return KafkaRecordSerializationSchema.<String>builder()
                .setTopic(topic)
                .setValueSerializationSchema(new SimpleStringSchema())
                .build();
    }

    private static KafkaSink<String> kafkaSink(String brokers, String topic, String transactionalPrefix) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(daySerializer(topic))
                .setDeliveryGuarantee(org.apache.flink.connector.base.DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(transactionalPrefix)
                .setProperty("transaction.timeout.ms", "60000")
                .build();
    }

    private static class JsonMapper implements MapFunction<MarketDayEvent, String> {
        @Override
        public String map(MarketDayEvent event) throws Exception {
            return MAPPER.writeValueAsString(event);
        }
    }

    private static class DailyDedupWindow extends ProcessWindowFunction<MarketDayEvent, MarketDayEvent, String, TimeWindow> {
        private final long dedupCacheEntries;
        private final boolean transactionVisibility;
        private transient ValueState<HashSet<String>> seenEventIds;
        private transient DailyEventDeduplicator deduplicator;

        private DailyDedupWindow(long dedupCacheEntries, boolean transactionVisibility) {
            this.dedupCacheEntries = dedupCacheEntries;
            this.transactionVisibility = transactionVisibility;
        }

        @Override
        public void open(OpenContext openContext) {
            seenEventIds = getRuntimeContext().getState(new ValueStateDescriptor<>("seen-event-ids", TypeInformation.of(new TypeHint<HashSet<String>>() {})));
            deduplicator = new DailyEventDeduplicator(dedupCacheEntries);
        }

        @Override
        public void process(String key, Context context, Iterable<MarketDayEvent> elements, Collector<MarketDayEvent> out) throws Exception {
            MarketDayEvent result = deduplicator.deduplicate(key, elements, seenEventIds::value, seenEventIds::update);
            if (result == null) return;
            result.payload.observations.sort(Comparator.comparing(observation -> observation.code));
            long assets = result.payload.observations.stream().map(observation -> observation.code).distinct().count();
            if (assets != result.payload.observations.size()) throw new IllegalArgumentException("Duplicate asset in " + key);
            result.windowStart = context.window().getStart();
            result.windowEnd = context.window().getEnd();
            result.inputRecords = result.payload.observations.size();
            result.assetCount = (int) assets;
            out.collect(transactionVisibility ? BenchmarkTransactionTrace.stamp(result, context.currentWatermark()) : result);
        }
    }
}
