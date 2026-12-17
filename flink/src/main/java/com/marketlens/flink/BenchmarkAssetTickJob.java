package com.marketlens.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;

/** Opt-in high-cardinality partition/parallelism capacity probe, outside replay semantics. */
public final class BenchmarkAssetTickJob {
    private static final ObjectMapper JSON = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    static void execute(ParameterTool params) throws Exception {
        String run = params.getRequired("runId");
        String input = params.getRequired("inputTopic");
        String output = params.getRequired("outputTopic");
        String brokers = params.get("bootstrapServers", "kafka:9092");
        String group = "marketlens-flink-" + run;
        int parallelism = params.getInt("benchmarkTickParallelism", 0);
        long checkpoint = params.getLong("checkpointInterval", 5000);
        String checkpointDir = params.getRequired("checkpointDir");
        if (!run.matches("[a-f0-9]{32}") || !input.equals("marketlens.rt." + run + ".ticks-in")
                || !output.equals("marketlens.rt." + run + ".ticks-out")
                || !"rt-ticks-v1".equals(params.getRequired("sessionId"))
                || checkpoint != 5000 || parallelism < 1 || parallelism > 8) {
            throw new IllegalArgumentException("Benchmark topic/run/parallelism is not isolated");
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(checkpoint, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
        env.configure(conf);

        KafkaSource<BenchmarkAssetEvent> source = KafkaSource.<BenchmarkAssetEvent>builder()
                .setBootstrapServers(brokers)
                .setTopics(input)
                .setGroupId(group)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new TickDeserializer())
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("enable.auto.commit", "false")
                .build();
        DataStream<BenchmarkAssetEvent> results = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Benchmark point source")
                .uid("benchmark-point-source")
                .filter(event -> run.equals(event.runId))
                .uid("benchmark-run-only")
                .keyBy(BenchmarkAssetTickJob::stateKey)
                .flatMap(new PointReturn()).uid("benchmark-keyed-return");
        KafkaSink<BenchmarkAssetEvent> sink = KafkaSink.<BenchmarkAssetEvent>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer((event, context, timestamp) -> new org.apache.kafka.clients.producer.ProducerRecord<>(
                        output, event.code.getBytes(java.nio.charset.StandardCharsets.UTF_8), serialize(event)))
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("marketlens-tick-v1-" + run + "-")
                .setProperty("transaction.timeout.ms", "60000")
                .build();
        results.sinkTo(sink).uid("benchmark-transaction-sink");
        env.execute("MarketLens benchmark point stream " + run);
    }

    private static byte[] serialize(BenchmarkAssetEvent event) {
        try {
            return JSON.writeValueAsBytes(event);
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("Cannot serialize point event", error);
        }
    }

    static final class TickDeserializer extends org.apache.flink.api.common.serialization.AbstractDeserializationSchema<BenchmarkAssetEvent> {
        private static final ObjectMapper MAPPER = new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

        @Override
        public BenchmarkAssetEvent deserialize(byte[] bytes) throws java.io.IOException {
            BenchmarkAssetEvent event = MAPPER.readValue(bytes, BenchmarkAssetEvent.class);
            if (event.schemaVersion != 1 || event.eventId == null || event.runId == null || event.cycle < 0
                    || event.logReturn != null || event.sampleCount != null
                    || event.code == null || event.code.isBlank() || event.eventDate == null
                    || !Double.isFinite(event.value)
                    || !("market.benchmark.tick.v1".equals(event.eventType)
                    || "market.benchmark.cycle-end.v1".equals(event.eventType))) {
                throw new java.io.IOException("Invalid isolated point event");
            }
            return event;
        }
    }

    static Double calculate(String priorDate, Double prior, BenchmarkAssetEvent event) {
        if (priorDate != null && event.eventDate.compareTo(priorDate) <= 0) {
            throw new IllegalArgumentException("Out-of-order asset tick");
        }
        return prior != null && prior > 0 && event.value > 0 ? Math.log(event.value / prior) : null;
    }

    static String stateKey(BenchmarkAssetEvent event) {
        return event.code;
    }

    private static final class PointReturn extends RichFlatMapFunction<BenchmarkAssetEvent, BenchmarkAssetEvent> {
        private transient ValueState<Double> previous;
        private transient ValueState<String> previousDate;

        @Override
        public void open(OpenContext context) {
            previous = getRuntimeContext().getState(new ValueStateDescriptor<>("previous-close", Double.class));
            previousDate = getRuntimeContext().getState(new ValueStateDescriptor<>("previous-date", String.class));
        }

        @Override
        public void flatMap(BenchmarkAssetEvent event, Collector<BenchmarkAssetEvent> out) throws Exception {
            if ("market.benchmark.cycle-end.v1".equals(event.eventType)) {
                previous.clear();
                previousDate.clear();
                return;
            }
            event.logReturn = calculate(previousDate.value(), previous.value(), event);
            event.sampleCount = event.logReturn == null ? 0 : 1;
            previous.update(event.value);
            previousDate.update(event.eventDate);
            out.collect(event);
        }
    }
}
