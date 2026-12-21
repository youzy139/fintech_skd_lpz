package com.marketlens.flink;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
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

import java.io.IOException;
import java.io.Serializable;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Isolated single-day preview. Neither output represents a finalized daily window. */
public final class BenchmarkIncrementalJob {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String GROUP = "marketlens-flink-";

    static void requireIsolated(ParameterTool params) {
        String run = params.getRequired("runId");
        String prefix = "marketlens.rt." + run + ".inc-";
        if (!run.matches("[a-f0-9]{32}") || !"rt-incremental-v1".equals(params.getRequired("sessionId"))
                || !params.getRequired("inputTopic").equals(prefix + "in")
                || !params.getRequired("previewTopic").equals(prefix + "preview")
                || !params.getRequired("outputTopic").equals(prefix + "out")
                || !params.getRequired("groupId").equals(GROUP + run)
                || params.getLong("checkpointInterval", 5000) != 5000) {
            throw new IllegalArgumentException("Expected isolated incremental benchmark");
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        requireIsolated(params);
        String run = params.getRequired("runId");
        String brokers = params.getRequired("bootstrapServers");
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, params.getRequired("checkpointDir"));
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.configure(conf);
        env.setParallelism(1);
        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        var source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setPartitions(Set.of(new TopicPartition(params.getRequired("inputTopic"), 0)))
                .setGroupId(GROUP + run)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("enable.auto.commit", "false")
                .build();
        var results = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Isolated quote source")
                .uid("inc-input-v1")
                .flatMap(new Cursor(run)).uid("inc-day-v1");
        results.sinkTo(KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(DailyWindowJob.daySerializer(params.getRequired("previewTopic")))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("enable.idempotence", "true")
                .setProperty("acks", "all")
                .build()).uid("inc-preview-v1");
        results.sinkTo(KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(DailyWindowJob.daySerializer(params.getRequired("outputTopic")))
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("marketlens-inc-v1-" + run + "-")
                .setProperty("transaction.timeout.ms", "60000")
                .build()).uid("inc-transaction-v1");
        env.execute("MarketLens incremental preview " + run);
    }

    /** Bounded, single-owner input ledger. Restore rebuilds the cache without emitting old previews. */
    static final class Cursor extends RichFlatMapFunction<String, String> implements CheckpointedFunction {
        private final String run;
        private transient ListState<String> ledger;
        private transient Day day;

        Cursor(String run) { this.run = run; }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ledger = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("inc-accepted-v1", String.class));
            day = new Day(run);
            if (context.isRestored()) {
                for (String event : ledger.get()) day.accept(event, false);
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            // The managed list is updated in the same mailbox turn as each accepted input.
        }

        @Override
        public void flatMap(String event, Collector<String> out) throws Exception {
            int before = day.accepted();
            String preview = day.accept(event, true);
            if (day.accepted() > before) ledger.add(event);
            if (preview != null) out.collect(preview);
        }
    }

    private record Quote(int asset, long revision, double value) implements Serializable {}

    static final class Day implements Serializable {
        private final String run;
        private final boolean retainHistory;
        private final boolean allowTrigger;
        private final ArrayList<Quote> seen = new ArrayList<>();
        private final Map<String, Integer> codes = new HashMap<>();
        private long[] revisions;
        private JsonNode seed;
        private IncrementalClose cache;
        private long sequence;
        private long accepted;

        Day(String run) { this(run, true, false); }

        Day(String run, boolean retainHistory) { this(run, retainHistory, false); }

        Day(String run, boolean retainHistory, boolean allowTrigger) {
            this.run = run;
            this.retainHistory = retainHistory;
            this.allowTrigger = allowTrigger;
        }

        int accepted() { return seed == null ? 0 : (int) accepted; }

        String currentDay() { return seed == null ? null : seed.path("day").textValue(); }

        String accept(String raw, boolean emit) throws IOException {
            return accept(raw, emit, null);
        }

        String accept(String raw, boolean emit, PreviewTrace.Completion trace) throws IOException {
            if (raw.length() > 900_000) throw new IllegalArgumentException("Oversized input");
            JsonNode input = JSON.readTree(raw);
            if (!input.isObject() || integer(input, "schema_version") != 1
                    || !run.equals(input.path("run_id").textValue())) {
                throw new IllegalArgumentException("Wrong schema or run");
            }
            String kind = input.path("kind").textValue();
            if ("state_trigger".equals(kind)) {
                if (!allowTrigger || seed == null || sequence < 1 || input.size() != 6
                        || !seed.get("day").equals(input.path("day"))
                        || integer(input, "state_version") < 1
                        || integer(input, "feature_seq") != sequence) {
                    throw new IllegalArgumentException("Invalid state trigger");
                }
                if (!emit) return null;
                ObjectNode output = ((ObjectNode) input).deepCopy();
                output.set("features", cache.features());
                return JSON.writeValueAsString(output);
            }
            long seq = integer(input, "seq");
            if ("seed".equals(kind)) {
                if (seq != 0 || input.size() != 7) throw new IllegalArgumentException("Invalid seed");
                if (seed == null) initialize(input);
                else if (!seed.equals(input)) throw new IllegalArgumentException("Changed seed");
                return null;
            }
            if (seed == null || !"quote".equals(kind) || input.size() != 8 || raw.length() > 2048
                    || !seed.get("day").equals(input.path("day")) || seq < 1 || seq > 1_000_000
                    || seq > sequence + 1) throw new IllegalArgumentException("Invalid quote sequence or day");
            String code = input.path("code").textValue();
            Integer asset = codes.get(code);
            if (asset == null) throw new IllegalArgumentException("Unknown code");
            Quote quote = new Quote(asset, integer(input, "revision"), price(input.path("value")));
            if (seq <= sequence) {
                if (retainHistory && !quote.equals(seen.get((int) seq - 1))) {
                    throw new IllegalArgumentException("Conflicting retry");
                }
                return null;
            }
            if (quote.revision <= revisions[asset]) throw new IllegalArgumentException("Stale revision");
            long start = System.nanoTime();
            cache.update(asset, quote.value);
            if (retainHistory) seen.add(quote);
            sequence = seq;
            accepted++;
            revisions[asset] = quote.revision;
            if (!emit) return null;
            ObjectNode features = cache.features();
            long completed = System.nanoTime();
            long elapsed = completed - start;
            if (trace != null) trace.mark(completed);
            ObjectNode output = ((ObjectNode) input).deepCopy();
            output.remove("kind");
            output.set("features", features);
            output.put("compute_ns", elapsed);
            return JSON.writeValueAsString(output);
        }

        private void initialize(JsonNode input) {
            LocalDate date = date(input.path("day"));
            JsonNode universe = input.path("codes"), history = input.path("history");
            if (!universe.isArray() || universe.isEmpty() || universe.size() > 256
                    || !history.isArray() || history.size() != RollingCloseFeatures.LOOKBACK) {
                throw new IllegalArgumentException("Invalid seed dimensions");
            }
            for (JsonNode value : universe) {
                String code = value.textValue();
                if (code == null || code.isBlank() || codes.putIfAbsent(code, codes.size()) != null) {
                    throw new IllegalArgumentException("Invalid or duplicate asset");
                }
            }
            double[][] rows = new double[history.size()][codes.size()];
            LocalDate previous = null;
            for (int t = 0; t < history.size(); t++) {
                JsonNode row = history.get(t);
                LocalDate stamp = date(row.path("date"));
                JsonNode prices = row.path("prices");
                if (!stamp.isBefore(date) || (previous != null && !stamp.isAfter(previous))
                        || row.size() != 2 || !prices.isObject() || prices.isEmpty()) {
                    throw new IllegalArgumentException("Invalid historical panel");
                }
                previous = stamp;
                double[] values = rows[t];
                Arrays.fill(values, Double.NaN);
                prices.fields().forEachRemaining(entry -> {
                    Integer asset = codes.get(entry.getKey());
                    if (asset == null) throw new IllegalArgumentException("Unexpected historical asset");
                    values[asset] = price(entry.getValue());
                });
            }
            cache = new IncrementalClose(rows);
            revisions = new long[codes.size()];
            seed = input;
            accepted = 1;
        }

        private static LocalDate date(JsonNode node) {
            if (!node.isTextual()) throw new IllegalArgumentException("Expected ISO date");
            return LocalDate.parse(node.textValue());
        }

        private static long integer(JsonNode input, String field) {
            JsonNode value = input.path(field);
            if (!value.isIntegralNumber() || !value.canConvertToLong()) throw new IllegalArgumentException(field);
            return value.longValue();
        }

        private static double price(JsonNode value) {
            if (!value.isNumber() || !Double.isFinite(value.doubleValue())) throw new IllegalArgumentException("Invalid close");
            return value.doubleValue();
        }
    }
}
