package org.apache.flink.connector.kafka.source;

import com.marketlens.flink.CommitProbe;
import com.marketlens.flink.SourceTrace;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics;
import org.apache.flink.connector.kafka.source.reader.KafkaRecordEmitter;
import org.apache.flink.connector.kafka.source.reader.KafkaSourceReader;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.UserCodeClassLoader;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.Properties;

/**
 * Package access to the 5.0.0-2.2 source constructor. Only for the isolated
 * earliest/unbounded job without rack selection. Keep the stock enumerator,
 * checkpoint serializers, emitter, split state and checkpoint callbacks.
 */
public final class MarketLensCommitSource<T> extends KafkaSource<T> {
    private static final long serialVersionUID = 1L;
    private final KafkaRecordDeserializationSchema<T> decoder;
    private final String run;
    private final boolean wake;

    public MarketLensCommitSource(KafkaSource<T> source, KafkaRecordDeserializationSchema<T> decoder,
                                  String run, boolean wake) {
        super(source.getKafkaSubscriber(), OffsetsInitializer.earliest(), source.getStoppingOffsetsInitializer(),
                source.getBoundedness(), decoder, properties(source), null);
        this.decoder = decoder;
        this.run = run;
        this.wake = wake;
    }

    private static Properties properties(KafkaSource<?> source) {
        var props = new Properties();
        props.putAll(source.getConfiguration().toMap());
        return props;
    }

    @Override
    public SourceReader<T, KafkaPartitionSplit> createReader(SourceReaderContext context) throws Exception {
        decoder.open(new DeserializationSchema.InitializationContext() {
            public MetricGroup getMetricGroup() { return context.metricGroup().addGroup("deserializer"); }
            public UserCodeClassLoader getUserCodeClassLoader() { return context.getUserCodeClassLoader(); }
        });
        var metrics = new KafkaSourceReaderMetrics(context.metricGroup());
        var queue = new FutureCompletingBlockingQueue<RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>>>();
        var trace = SourceTrace.enabled()
                ? new SourceTrace.Reader<>(decoder, run, context.getIndexOfSubtask()) : null;
        var manager = new CommitProbe(queue, properties(this), context, metrics, run, wake, trace);
        return new KafkaSourceReader<T>(queue, manager, trace == null ? new KafkaRecordEmitter<>(decoder) : trace,
                getConfiguration(), context, metrics) {
            @Override
            public void close() throws Exception {
                try (trace) {
                    super.close();
                }
            }

            @Override
            public void notifyCheckpointComplete(long checkpoint) throws Exception {
                manager.checkpoint(checkpoint);
                super.notifyCheckpointComplete(checkpoint);
            }
        };
    }
}
