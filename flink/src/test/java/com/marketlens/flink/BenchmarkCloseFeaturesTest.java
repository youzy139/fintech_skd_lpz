package com.marketlens.flink;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class BenchmarkCloseFeaturesTest {
    private static MarketDayEvent panel(int day, double... prices) {
        MarketDayEvent event = new MarketDayEvent();
        event.eventTime = java.time.LocalDate.of(2000, 1, 1).plusDays(day - 1).toString();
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
    void requiresCompleteTrendAndUsesSixtyDateLagEvenWithGaps() {
        var rows = new ArrayList<MarketDayEvent>();
        for (int i = 1; i <= 61; i++) rows.add(panel(i, i, 2 * i));
        assertNull(RollingCloseFeatures.compute(rows.subList(0, 19)).trend());
        assertNull(RollingCloseFeatures.compute(rows.subList(0, 60)).momentum());
        rows.set(50, panel(51, 51));
        rows.set(0, panel(1, -1, 2));
        var features = RollingCloseFeatures.compute(rows);
        assertEquals((-62.0 + 60.0) / 2, features.momentum(), 1e-12);
        assertEquals(61 / 51.5 - 1, features.trend(), 1e-12);
        assertEquals(1, features.correlation(), 1e-12);
    }

    @Test
    void countsOnlyOverlappingReturnsAndIgnoresConstantPairs() {
        var rows = new ArrayList<MarketDayEvent>();
        for (int i = 1; i <= 23; i++) rows.add(panel(i, i, 1.0 / i, 2));
        rows.set(10, panel(11, 11, -1, 2));
        assertNull(RollingCloseFeatures.compute(rows.subList(0, 22)).correlation());
        assertEquals(-1.0, RollingCloseFeatures.compute(rows).correlation(), 1e-12);
    }

    @Test
    void refusesInfiniteMomentumInsteadOfEmittingAnInvalidNumber() {
        var rows = new ArrayList<MarketDayEvent>();
        for (int i = 0; i <= 60; i++) rows.add(panel(i + 1, i));
        assertThrows(ArithmeticException.class, () -> RollingCloseFeatures.compute(rows));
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
