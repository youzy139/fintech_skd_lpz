package com.marketlens.flink;

import org.apache.flink.connector.base.source.reader.RecordsBySplits;
import org.apache.flink.connector.base.source.reader.fetcher.SingleThreadFetcherManager;
import org.apache.flink.connector.base.source.reader.fetcher.SplitFetcherTask;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.kafka.source.split.KafkaPartitionSplit;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class CommitProbeTest {
    private static final Map<TopicPartition, OffsetAndMetadata> OFFSETS =
            Map.of(new TopicPartition("isolated", 3), new OffsetAndMetadata(9));

    @Test
    void signalDoesNotCommitAndARecordRacingWithWakeIsRetained() throws Exception {
        var entered = new CountDownLatch(1);
        var wake = new CountDownLatch(1);
        var gate = new CommitProbe.Gate(wake::countDown);
        var result = new AtomicReference<Map<TopicPartition, OffsetAndMetadata>>();
        var ticket = new CommitProbe.Ticket("test", "3:9", (offsets, err) -> result.set(offsets));
        var split = new KafkaPartitionSplit(new TopicPartition("isolated", 3), 9);
        var caller = new AtomicReference<Thread>();
        var dispatched = new CompletableFuture<Thread>();
        var reader = new SplitReader<Integer, KafkaPartitionSplit>() {
            private boolean delivered;
            private final CountDownLatch stop = new CountDownLatch(1);
            public void close() { stop.countDown(); }
            public void wakeUp() { stop.countDown(); }
            public void handleSplitsChanges(SplitsChange<KafkaPartitionSplit> change) {}

            public RecordsBySplits<Integer> fetch() {
                var rows = new RecordsBySplits.Builder<Integer>();
                gate.entering();
                try {
                    if (delivered) {
                        assertTrue(stop.await(5, TimeUnit.SECONDS));
                    } else {
                        caller.set(Thread.currentThread());
                        entered.countDown();
                        assertTrue(wake.await(5, TimeUnit.SECONDS));
                        rows.add(split, 17);
                        delivered = true;
                    }
                    return rows.build();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                } finally {
                    gate.returned();
                }
            }
        };
        var manager = new SingleThreadFetcherManager<Integer, KafkaPartitionSplit>(() -> reader) {
            void submit() {
                getRunningFetcher().enqueueTask(new SplitFetcherTask() {
                    public void wakeUp() {}
                    public boolean run() {
                        assertTrue(gate.starting(ticket) <= ticket.submitted);
                        dispatched.complete(Thread.currentThread());
                        return true;
                    }
                });
                gate.queued(ticket);
            }
        };
        try {
            manager.addSplits(List.of(split));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            manager.submit();
            assertSame(caller.get(), dispatched.get(5, TimeUnit.SECONDS));
            assertNotSame(Thread.currentThread(), caller.get());
            assertTrue(ticket.signalled);
            assertNull(result.get());
            var rows = manager.getQueue().poll();
            assertEquals(split.splitId(), rows.nextSplit());
            assertEquals(17, rows.nextRecordFromSplit());
            assertNull(rows.nextRecordFromSplit());
            assertNull(rows.nextSplit());
            ticket.onComplete(OFFSETS, null);
            assertSame(OFFSETS, result.get());
        } finally {
            manager.close(5000);
        }
    }

    @Test
    void enqueueBetweenTaskSelectionAndFetchCannotMissOrLeakWakeup() {
        var signals = new AtomicInteger();
        var gate = new CommitProbe.Gate(signals::incrementAndGet);
        var a = new CommitProbe.Ticket("a", "3:9", (offsets, err) -> fail());
        gate.queued(a);
        assertEquals(0, signals.get());
        gate.entering();
        assertEquals(1, signals.get());
        gate.returned();
        gate.starting(a);
        gate.entering();
        gate.queued(a);  // late mailbox return after fast fetcher dispatch
        gate.returned();
        assertEquals(1, signals.get());
    }

    @Test
    void queuedCheckpointsKeepTheirOwnCallbacks() {
        var signals = new AtomicInteger();
        var gate = new CommitProbe.Gate(signals::incrementAndGet);
        var outcomes = new java.util.ArrayList<Exception>();
        gate.entering();
        var first = new CommitProbe.Ticket("1", "3:8", (offsets, err) -> outcomes.add(err));
        var next = new CommitProbe.Ticket("2", "3:9", (offsets, err) -> outcomes.add(err));
        gate.queued(first);
        gate.queued(next);
        gate.returned();
        gate.starting(first);
        gate.starting(next);
        assertTrue(outcomes.isEmpty());
        var timeout = new TimeoutException();
        first.onComplete(Map.of(), timeout);
        next.onComplete(OFFSETS, null);
        assertEquals(2, outcomes.size());
        assertSame(timeout, outcomes.get(0));
        assertNull(outcomes.get(1));
        gate.entering();
        assertEquals(2, signals.get());
    }

    @Test
    void failuresReachFlinkWithoutRetriesOrSuccessSubstitution() {
        for (var error : new Exception[] {new TimeoutException(), new CommitFailedException(),
                new RebalanceInProgressException("concurrent group member")}) {
            var seen = new AtomicInteger();
            var ticket = new CommitProbe.Ticket("test", "3:9", (offsets, failure) -> {
                assertSame(OFFSETS, offsets);
                assertSame(error, failure);
                seen.incrementAndGet();
            });
            new CommitProbe.Gate(() -> fail()).starting(ticket);
            ticket.onComplete(OFFSETS, error);
            assertEquals(1, seen.get());
        }
    }
}
