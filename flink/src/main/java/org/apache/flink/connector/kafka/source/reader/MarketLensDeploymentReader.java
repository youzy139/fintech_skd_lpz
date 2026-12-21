package org.apache.flink.connector.kafka.source.reader;

import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.kafka.source.metrics.KafkaSourceReaderMetrics;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/** Reports the Kafka consumer's resolved starting positions on the fetcher thread. */
public class MarketLensDeploymentReader extends KafkaPartitionSplitReader {
    private final Path marker;
    private final Map<String, Long> offsets = new TreeMap<>();

    public MarketLensDeploymentReader(Properties props, SourceReaderContext context,
                                      KafkaSourceReaderMetrics metrics, String deploymentToken) {
        super(props, context, metrics);
        marker = deploymentToken == null ? null : Path.of("/opt/flink/checkpoints/p4-deployment",
                deploymentToken, "reader-" + context.getIndexOfSubtask());
    }

    @Override
    public void handleSplitsChanges(SplitsChange<KafkaPartitionSplit> change) {
        super.handleSplitsChanges(change);
        if (marker == null) return;
        for (KafkaPartitionSplit split : change.splits()) {
            offsets.put(split.getTopic() + " " + split.getPartition(), getConsumerPosition(split.getTopicPartition(), "initial checkpoint readiness"));
        }
        var evidence = new StringBuilder().append(System.currentTimeMillis()).append('\n');
        offsets.forEach((partition, offset) -> evidence.append(partition).append(' ').append(offset).append('\n'));
        try {
            Path temporary = Files.createTempFile(marker.getParent(), "reader-", ".tmp");
            try {
                Files.writeString(temporary, evidence);
                // The isolated driver runs under a different UID from Flink.
                Files.setPosixFilePermissions(temporary, java.nio.file.attribute.PosixFilePermissions.fromString("rw-r--r--"));
                Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(temporary);
            }
        } catch (IOException error) {
            throw new UncheckedIOException("Cannot publish SourceReader readiness", error);
        }
    }
}
