package com.marketlens.flink;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import static org.junit.jupiter.api.Assertions.*;

class BenchmarkAssetTickJobTest {
    @Test
    void rejectsNonBenchmarkMessages() {
        assertThrows(IOException.class, () -> new BenchmarkAssetTickJob.TickDeserializer().deserialize(
                "{\"schema_version\":1,\"event_type\":\"market.replay.day.v1\"}".getBytes()));
    }

    @Test
    void validatesOrderAndUsesOnlyPositivePairs() {
        BenchmarkAssetEvent tick = new BenchmarkAssetEvent();
        tick.eventDate = "2020-04-21";
        tick.value = 11;
        assertNull(BenchmarkAssetTickJob.calculate(null, null, tick));
        assertNull(BenchmarkAssetTickJob.calculate("2020-04-20", -13.1, tick));
        assertEquals(Math.log(1.1), BenchmarkAssetTickJob.calculate("2020-04-20", 10.0, tick), 1e-12);
        assertThrows(IllegalArgumentException.class,
                () -> BenchmarkAssetTickJob.calculate("2020-04-21", 10.0, tick));
        tick.value = 0;
        assertNull(BenchmarkAssetTickJob.calculate("2020-04-20", 10.0, tick));
    }

    @Test
    void keepsEachAssetOnOneKeyAcrossCyclesForExplicitStateReset() {
        BenchmarkAssetEvent before = new BenchmarkAssetEvent();
        before.code = "A";
        before.cycle = 0;
        BenchmarkAssetEvent after = new BenchmarkAssetEvent();
        after.code = "A";
        after.cycle = 1;
        assertEquals(BenchmarkAssetTickJob.stateKey(before), BenchmarkAssetTickJob.stateKey(after));
    }
}
