package com.marketlens.flink;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class BenchmarkCloseFeaturesTest {
    private static MarketDayEvent panel(int day, double... prices) {
        MarketDayEvent event = new MarketDayEvent();
        event.eventTime = "2000-01-%02d".formatted(day);
        event.source = "synthetic.close.v1";
        event.payload = new MarketDayEvent.Payload();
        event.payload.observations = new ArrayList<>();
        for (double price : prices) {
            AssetObservation item = new AssetObservation();
            item.code = "C" + event.payload.observations.size();
            item.value = price;
            event.payload.observations.add(item);
        }
        return event;
    }

    @Test
    void excludesMissingAndNonpositiveWithoutForwardFill() {
        double[] history = new double[20];
        Arrays.fill(history, Double.NaN);
        var first = panel(1, 10, -13.1, 7);
        var second = panel(2, 11, 5, 0, 9);
        assertNull(BenchmarkCloseFeatures.advance(null, first, history).marketReturn());
        var features = BenchmarkCloseFeatures.advance(first, second, history);
        assertEquals(1, features.sampleCount());
        assertEquals(Math.log(1.1), features.marketReturn(), 1e-14);
        assertNull(features.volatility());
        assertNull(BenchmarkCloseFeatures.advance(second, panel(3, 0), history).marketReturn());
    }

    @Test
    void requiresTwentyConsecutiveReturnsAndUsesSampleDeviation() {
        double[] history = new double[20];
        Arrays.fill(history, Double.NaN);
        for (int i = 1; i < 20; i++) {
            assertNull(BenchmarkCloseFeatures.advance(panel(i, 1), panel(i + 1, 1), history).volatility());
        }
        var last = BenchmarkCloseFeatures.advance(panel(20, 1), panel(21, 2), history);
        assertEquals(Math.log(2) * Math.sqrt(252.0 / 20), last.volatility(), 1e-12);
        assertNull(BenchmarkCloseFeatures.advance(panel(21, 2), panel(22, 0), history).volatility());
    }

    @Test
    void rejectsReversedTimeAndMixedSources() {
        var current = panel(1, 10);
        assertThrows(IllegalArgumentException.class,
                () -> BenchmarkCloseFeatures.advance(panel(2, 9), current, new double[20]));
        current.source = "sqlite.asset-catalog";
        assertThrows(IllegalArgumentException.class,
                () -> BenchmarkCloseFeatures.advance(null, current, new double[20]));
        var next = panel(2, 11);
        next.source = "competition.close.v1";
        assertThrows(IllegalArgumentException.class,
                () -> BenchmarkCloseFeatures.advance(panel(1, 10), next, new double[20]));
    }

    @Test
    void cannotSendFeaturesToReplayTopics() {
        String run = "a".repeat(32);
        String prefix = "marketlens.rt." + run + ".";
        BenchmarkCloseFeatures.requireIsolated("rt-close-v1", run,
                prefix + "input", prefix + "output", prefix + "late");
        assertThrows(IllegalArgumentException.class, () -> BenchmarkCloseFeatures.requireIsolated(
                "rt-close-v1", run, prefix + "input", "marketlens.features.days.v1", prefix + "late"));
    }
}
