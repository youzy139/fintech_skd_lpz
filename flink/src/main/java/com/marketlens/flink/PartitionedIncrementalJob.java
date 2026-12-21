package com.marketlens.flink;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.MarketLensCommitSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;

/** One isolated market day per job. Different runs have independent sources, state and transactions. */
public final class PartitionedIncrementalJob {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    static final String GROUP = "marketlens-flink-partitioned-";
    static final String SESSION = "rt-incremental-partitioned-v1";

    private PartitionedIncrementalJob() {}

    static void requireIsolated(ParameterTool params) {
        String run = params.getRequired("runId");
        String prefix = "marketlens.rt." + run + ".inc-partitioned-";
        int count = params.getInt("partitionCount", 0);
        int readers = params.getInt("parallelism", 1);
        int buffer = params.getInt("bufferMs", 100);
        String deploymentToken = params.get("deploymentToken");
        String diagnosticRun = params.get("diagnosticRun");
        if (!run.matches("[a-f0-9]{32}") || !SESSION.equals(params.getRequired("sessionId"))
                || !params.getRequired("inputTopic").equals(prefix + "in")
                || !params.getRequired("previewTopic").equals(prefix + "preview")
                || !params.getRequired("outputTopic").equals(prefix + "out")
                || !params.getRequired("groupId").equals(GROUP + run)
                || params.getLong("checkpointInterval", 5000) != 5000
                || !Set.of("stock", "trace", "wake").contains(params.get("sourceCommit", "stock"))
                || deploymentToken != null && (!deploymentToken.matches("[a-f0-9]{32}")
                                               || !params.get("sourceCommit", "stock").equals("wake"))
                || params.getBoolean("firstCreditTrace", false) && deploymentToken == null
                || diagnosticRun != null && (deploymentToken == null || diagnosticRun.equals(run)
                                              || !diagnosticRun.matches("d1a6[a-f0-9]{28}"))
                || count < 1 || count > 256 || readers < 1 || readers > Math.min(count, 4)
                || buffer != 100 && buffer != 5) {
            throw new IllegalArgumentException("Expected isolated partitioned incremental benchmark");
        }
    }

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        requireIsolated(params);
        String run = params.getRequired("runId");
        String brokers = params.getRequired("bootstrapServers");
        int count = params.getInt("partitionCount");
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, params.getRequired("checkpointDir"));
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.configure(conf);
        env.setParallelism(1);
        env.setBufferTimeout(params.getInt("bufferMs", 100));
        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        Set<TopicPartition> partitions = new HashSet<>();
        String topic = params.getRequired("inputTopic");
        for (int i = 0; i < count; i++) partitions.add(new TopicPartition(topic, i));
        String diagnostic = params.get("diagnosticRun");
        String diagnosticTopic = diagnostic == null ? null : topic(diagnostic, "in");
        if (diagnosticTopic != null) {
            for (int i = 0; i < count; i++) partitions.add(new TopicPartition(diagnosticTopic, i));
        }
        var decoder = new Decode(run, topic, count, params.getBoolean("firstCreditTrace", false),
                diagnostic, diagnosticTopic);
        var source = KafkaSource.<Input>builder()
                .setBootstrapServers(brokers)
                .setPartitions(partitions)
                .setGroupId(GROUP + run)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(decoder)
                .setProperty("commit.offsets.on.checkpoint", "true")
                .setProperty("enable.auto.commit", "false")
                .setProperty("isolation.level", "read_committed")
                .build();
        String mode = params.get("sourceCommit", "stock");
        if (!mode.equals("stock")) {
            source = new MarketLensCommitSource<>(source, decoder, run, mode.equals("wake"),
                    params.get("deploymentToken"));
        }
        var watermarks = WatermarkStrategy.<Input>forBoundedOutOfOrderness(Duration.ofDays(2))
                .withTimestampAssigner((item, timestamp) -> item.timestamp)
                .withIdleness(Duration.ofSeconds(30));
        // Each Kafka split gets its own time progression. Idle splits never stand in for explicit seals.
        var results = env.fromSource(source, watermarks, "Partitioned incremental source")
                .setParallelism(params.getInt("parallelism", 1)).uid("inc-partitioned-source-v1")
                .global().flatMap(new Cursor(run, count, diagnostic)).setParallelism(1)
                .name("partitioned-incremental-aggregate").uid("inc-partitioned-v1");
        results.sinkTo(KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(serializer(params.getRequired("previewTopic"), diagnostic, "preview"))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setProperty("enable.idempotence", "true")
                .setProperty("acks", "all")
                .build()).uid("inc-partitioned-preview-v1");
        results.sinkTo(KafkaSink.<String>builder()
                .setBootstrapServers(brokers)
                .setRecordSerializer(serializer(params.getRequired("outputTopic"), diagnostic, "out"))
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("marketlens-inc-partitioned-v1-" + run + "-")
                .setProperty("transaction.timeout.ms", "60000")
                .build()).uid("inc-partitioned-transaction-v1");
        env.execute("MarketLens partitioned incremental preview " + run);
    }

    private static String topic(String run, String suffix) {
        return "marketlens.rt." + run + ".inc-partitioned-" + suffix;
    }

    private static KafkaRecordSerializationSchema<String> serializer(String business, String diagnostic, String suffix) {
        var businessSerializer = DailyWindowJob.daySerializer(business);
        if (diagnostic == null) return businessSerializer;
        var diagnosticSerializer = DailyWindowJob.daySerializer(topic(diagnostic, suffix));
        return (result, context, timestamp) -> result.charAt(0) == 'D'
                ? diagnosticSerializer.serialize(result.substring(1), context, timestamp)
                : businessSerializer.serialize(result, context, timestamp);
    }

    /** Flink POJO. Preserve exact Kafka bytes for the partition digest and Savepoint replay. */
    public static final class Input {
        public int partition;
        public boolean diagnostic;
        public long offset;
        public long timestamp;
        public byte[] raw;
    }

    static final class Decode implements KafkaRecordDeserializationSchema<Input> {
        private static final Logger LOG = LoggerFactory.getLogger(Decode.class);
        private final String run, topic, diagnosticRun, diagnosticTopic;
        private final int count;
        private final boolean traceFirstCredit;
        private transient StringBuilder creditRecords, diagnosticRecords;

        Decode(String run, String topic, int count) {
            this(run, topic, count, false);
        }

        Decode(String run, String topic, int count, boolean traceFirstCredit) {
            this(run, topic, count, traceFirstCredit, null, null);
        }

        Decode(String run, String topic, int count, boolean traceFirstCredit, String diagnosticRun,
               String diagnosticTopic) {
            this.run = run;
            this.topic = topic;
            this.diagnosticRun = diagnosticRun;
            this.diagnosticTopic = diagnosticTopic;
            this.count = count;
            this.traceFirstCredit = traceFirstCredit;
        }

        @Override
        public TypeInformation<Input> getProducedType() { return TypeInformation.of(Input.class); }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Input> out) throws IOException {
            boolean diagnostic = record.topic().equals(diagnosticTopic);
            if ((!diagnostic && !topic.equals(record.topic())) || record.partition() < 0 || record.partition() >= count
                    || record.offset() < 0 || record.value() == null || record.value().length > 900_000) {
                throw new IllegalArgumentException("Invalid Kafka record");
            }
            Input item = new Input();
            item.partition = record.partition();
            item.diagnostic = diagnostic;
            item.offset = record.offset();
            item.raw = record.value();
            ObjectNode event = decode(item, diagnostic ? diagnosticRun : run);
            LocalDate day = LocalDate.parse(event.path("day").asText(""));
            item.timestamp = day.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli();
            switch (event.path("kind").asText("")) {
                case "seed" -> {
                    if (item.offset != 0 || event.size() != 8 || integer(event, "seq") != 0) {
                        throw new IllegalArgumentException("Expected initial partition seed");
                    }
                }
                case "seal" -> {
                    if (event.size() != 8 || integer(event, "partition") != item.partition) {
                        throw new IllegalArgumentException("Misrouted partition seal");
                    }
                    item.timestamp += Duration.ofDays(3).toMillis();
                    if (diagnostic && diagnosticRecords != null && diagnosticRecords.length() != 0) {
                        LOG.info("ML_FIRST_CREDIT_SOURCE {} {}", diagnosticRun, diagnosticRecords);
                        diagnosticRecords.setLength(0);
                    } else if (!diagnostic) {
                        flushCredit();
                    }
                }
                case "quote" -> {
                    String code = event.path("code").asText("");
                    byte[] key = code.getBytes(StandardCharsets.UTF_8);
                    if (event.size() != (diagnostic ? 11 : 9)
                            || diagnostic && (!"diagnostic".equals(event.path("event_type").textValue())
                                || !code.startsWith("diag.")
                                || !event.path("event_id").asText("").equals(diagnosticRun + ":" + integer(event, "seq"))
                                || integer(event, "seq") < 1 || integer(event, "seq") > 16)
                            || code.isBlank() || !event.path("code").isTextual()
                            || !Arrays.equals(record.key(), key) || Utils.toPositive(Utils.murmur2(key)) % count != item.partition
                            || integer(event, "revision") <= 0 || !event.path("value").isNumber()
                            || !Double.isFinite(event.get("value").doubleValue())) {
                        throw new IllegalArgumentException("Invalid or misrouted asset");
                    }
                    Instant timestamp = Instant.parse(event.path("event_time").asText(""));
                    if (!day.equals(LocalDate.ofInstant(timestamp, ZoneOffset.UTC))) {
                        throw new IllegalArgumentException("Quote outside its UTC day");
                    }
                    item.timestamp = timestamp.toEpochMilli();
                    if (traceFirstCredit) {
                        if (diagnostic) {
                            if (diagnosticRecords == null) diagnosticRecords = new StringBuilder();
                            appendCredit(diagnosticRecords, integer(event, "seq"), item.partition, item.offset);
                        } else {
                            traceCredit(integer(event, "seq"), item.partition, item.offset);
                        }
                    }
                }
                default -> throw new IllegalArgumentException("Unknown record kind");
            }
            out.collect(item);
        }

        private void traceCredit(long seq, int partition, long offset) {
            // Report the source mailbox's decoded row just before it is emitted.
            // Defer logging until after rows outside the observed prefix arrive.
            if (seq <= 128) {
                if (creditRecords == null) creditRecords = new StringBuilder();
                appendCredit(creditRecords, seq, partition, offset);
            } else {
                flushCredit();
            }
        }

        private static void appendCredit(StringBuilder records, long seq, int partition, long offset) {
            records.append(seq).append(',').append(partition).append(',')
                    .append(offset).append(',').append(System.currentTimeMillis()).append(';');
        }

        private void flushCredit() {
            if (creditRecords != null && creditRecords.length() != 0) {
                LOG.info("ML_FIRST_CREDIT_SOURCE {} {}", run, creditRecords);
                creditRecords.setLength(0);
            }
        }
    }

    private static ObjectNode decode(Input item, String run) throws IOException {
        JsonNode node = JSON.readTree(item.raw);
        if (!(node instanceof ObjectNode event) || integer(event, "schema_version") != 1
                || !run.equals(event.path("run_id").textValue())
                || !event.path("day").isTextual()
                || !"seed".equals(event.path("kind").textValue()) && item.raw.length > 2048) {
            throw new IllegalArgumentException("Invalid event or run");
        }
        return event;
    }

    private static long integer(JsonNode node, String key) {
        JsonNode value = node.path(key);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw new IllegalArgumentException(key);
        return value.longValue();
    }

    /** Append once in the same mailbox turn. Rebuild the prefix only on restore, never per event. */
    static final class Cursor extends RichFlatMapFunction<Input, String> implements CheckpointedFunction {
        private final String run;
        private final int count;
        private transient ListState<Input> ledger;
        private final String diagnosticRun;
        private transient PartitionedDay day, diagnosticDay;
        private transient Counter late, duplicates;

        Cursor(String run, int count) {
            this(run, count, null);
        }

        Cursor(String run, int count, String diagnosticRun) {
            this.run = run;
            this.count = count;
            this.diagnosticRun = diagnosticRun;
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            ledger = context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("inc-partitioned-input-v1", Input.class));
            day = new PartitionedDay(run, count);
            diagnosticDay = diagnosticRun == null ? null : new PartitionedDay(diagnosticRun, count);
            if (context.isRestored()) {
                for (Input item : ledger.get()) (item.diagnostic ? diagnosticDay : day).accept(item, null);
            }
        }

        @Override
        public void open(OpenContext context) {
            late = getRuntimeContext().getMetricGroup().counter("partitionedLate");
            duplicates = getRuntimeContext().getMetricGroup().counter("partitionedDuplicates");
            late.inc(day.late);
            duplicates.inc(day.duplicates);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            // Flink snapshots the managed input list with the Kafka offsets and sink transactions.
        }

        @Override
        public void flatMap(Input item, Collector<String> out) throws Exception {
            if (item.diagnostic) {
                diagnosticDay.accept(item, new Collector<>() {
                    @Override
                    public void collect(String row) { out.collect("D" + row); }
                    @Override
                    public void close() {}
                });
                ledger.add(item);
                return;
            }
            long oldLate = day.late, oldDuplicates = day.duplicates;
            day.accept(item, out);
            ledger.add(item);
            late.inc(day.late - oldLate);
            duplicates.inc(day.duplicates - oldDuplicates);
        }
    }

    private static final class Partition {
        final MessageDigest digest;
        long offset = -1, lastAccepted = -1;
        int count;
        byte[] seal;

        Partition() {
            try {
                digest = MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** Each run has an independent ordered prefix. Only a sealed, contiguous prefix is complete. */
    static final class PartitionedDay {
        private final BenchmarkIncrementalJob.Day day;
        private final String run;
        private final Partition[] partitions;
        private final Map<Long, byte[]> seen = new HashMap<>();
        private final Map<Long, Input> pending = new HashMap<>();
        private byte[] seed;
        private String date;
        private JsonNode latest;
        private long bytes, records, next = 1;
        private int sealed;
        long duplicates, late;

        PartitionedDay(String run, int count) {
            this.run = run;
            day = new BenchmarkIncrementalJob.Day(run);
            partitions = new Partition[count];
            Arrays.setAll(partitions, i -> new Partition());
        }

        void accept(Input item, Collector<String> out) throws IOException {
            bytes += item.raw.length;
            if (++records > 1_000_000 || bytes > 256L * 1024 * 1024) {
                throw new IllegalArgumentException("Single-day ledger limit");
            }
            Partition p = partitions[item.partition];
            ObjectNode event = decode(item, run);
            if (item.offset <= p.offset || p.offset < 0 && item.offset != 0) {
                throw new IllegalArgumentException("Invalid partition offset");
            }
            p.offset = item.offset;
            if (item.offset == 0) {
                if (!"seed".equals(event.path("kind").textValue())) throw new IllegalArgumentException("Seed required");
                if (seed == null) {
                    seed = item.raw;
                    date = event.path("day").textValue();
                    JsonNode vector = event.remove("partitions");
                    if (vector == null || !vector.isArray() || vector.size() != partitions.length) {
                        throw new IllegalArgumentException("Missing partition");
                    }
                    for (int i = 0; i < partitions.length; i++) {
                        if (!vector.get(i).isIntegralNumber() || !vector.get(i).canConvertToInt()
                                || vector.get(i).intValue() != i) throw new IllegalArgumentException("Invalid partition vector");
                    }
                    day.accept(event.toString(), false);
                } else if (!Arrays.equals(seed, item.raw)) throw new IllegalArgumentException("Changed seed");
                return;
            }
            if (!date.equals(event.path("day").textValue())) throw new IllegalArgumentException("Changed day");
            switch (event.path("kind").asText("")) {
                case "quote" -> quote(item, p, event, out);
                case "seal" -> seal(item, p, event, out);
                default -> throw new IllegalArgumentException("Invalid kind after seed");
            }
        }

        private void quote(Input item, Partition p, ObjectNode event, Collector<String> out) throws IOException {
            long seq = integer(event, "seq");
            if (seq <= 0 || seq > 1_000_000) throw new IllegalArgumentException("Invalid sequence");
            byte[] previous = seen.get(seq);
            if (previous != null) {
                if (!Arrays.equals(previous, item.raw)) throw new IllegalArgumentException("Conflicting retry");
                duplicates++;
                return;
            }
            if (p.seal != null) {
                // A new post-seal revision cannot reopen a partition or mutate the preview prefix.
                late++;
                return;
            }
            if (seq - next > 8192) throw new IllegalArgumentException("Reorder limit exceeded");
            seen.put(seq, item.raw);
            p.digest.update(item.raw);
            p.lastAccepted = item.offset;
            p.count++;
            if (seq != next) {
                pending.put(seq, item);
                return;
            }
            emitOrdered(event, item, out);
            Input buffered;
            while ((buffered = pending.remove(next)) != null) emitOrdered(decode(buffered, run), buffered, out);
        }

        private void emitOrdered(ObjectNode event, Input item, Collector<String> out) throws IOException {
            // Reuse the single-partition cache/validation, including history cutoff and revision checks.
            JsonNode time = event.remove("event_time");
            JsonNode eventType = item.diagnostic ? event.remove("event_type") : null;
            JsonNode eventId = item.diagnostic ? event.remove("event_id") : null;
            ObjectNode result = (ObjectNode) JSON.readTree(day.accept(event.toString(), true));
            latest = result.get("features");
            next++;
            if (out != null) {
                result.set("event_time", time);
                if (item.diagnostic) {
                    result.set("event_type", eventType);
                    result.set("event_id", eventId);
                }
                result.put("partition", item.partition).put("offset", item.offset).put("complete", false);
                out.collect(result.toString());
            }
        }

        private void seal(Input item, Partition p, ObjectNode event, Collector<String> out) {
            if (p.seal != null) {
                if (!Arrays.equals(p.seal, item.raw)) throw new IllegalArgumentException("Conflicting seal");
                return;
            }
            if (integer(event, "count") != p.count || integer(event, "last_offset") != p.lastAccepted
                    || !HexFormat.of().formatHex(p.digest.digest()).equals(event.path("digest").textValue())) {
                throw new IllegalArgumentException("Invalid partition seal");
            }
            p.seal = item.raw;
            if (++sealed != partitions.length) return;
            if (!pending.isEmpty() || latest == null || next != seen.size() + 1L) {
                throw new IllegalArgumentException("Incomplete sealed prefix");
            }
            // The completion marker is evidence, not authorization to publish FINAL on the preview path.
            if (out != null) {
                ObjectNode marker = JSON.createObjectNode().put("schema_version", 1).put("run_id", run)
                        .put("day", date).put("kind", "final").put("complete", true)
                        .put("partition_count", partitions.length).put("accepted_quotes", seen.size())
                        .put("duplicates", duplicates).put("late", late);
                marker.set("features", latest);
                out.collect(marker.toString());
            }
        }
    }
}
