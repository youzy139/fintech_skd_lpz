package com.marketlens.flink;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Sorted global price dates, including gaps in individual asset series. */
final class RollingCloseFeatures {
    static final int LOOKBACK = 60;
    private static final int MIN_PAIRS = 20;

    record Extra(Double momentum, Double trend, Double correlation) {}

    private static final class Mean {
        double sum;
        int count;

        void add(double value) {
            if (Double.isNaN(value)) return;
            if (!Double.isFinite(value)) throw new ArithmeticException("Non-finite close ratio");
            sum += value;
            count++;
        }

        Double value() {
            return count == 0 ? null : sum / count;
        }
    }

    static Extra compute(List<MarketDayEvent> rows) {
        int size = rows.size();
        if (size < BenchmarkCloseFeatures.WINDOW) return new Extra(null, null, null);
        if (size > LOOKBACK + 1) throw new IllegalArgumentException("Excess price history");
        Map<String, double[]> prices = new TreeMap<>();
        for (int t = 0; t < size; t++) {
            for (AssetObservation item : rows.get(t).payload.observations) {
                prices.computeIfAbsent(item.code, code -> {
                    double[] series = new double[size];
                    Arrays.fill(series, Double.NaN);
                    return series;
                })[t] = item.value;
            }
        }
        Mean momentum = new Mean();
        Mean trend = new Mean();
        Mean correlation = new Mean();
        double[][] series = prices.values().toArray(double[][]::new);
        for (int i = 0; i < series.length; i++) {
            double[] values = series[i];
            double today = values[size - 1];
            // Momentum and trend use raw closes. Only log returns mask nonpositive inputs.
            if (size == LOOKBACK + 1) momentum.add(today / values[0] - 1);
            double sum = 0;
            for (int t = size - BenchmarkCloseFeatures.WINDOW; t < size; t++) sum += values[t];
            trend.add(today / (sum / BenchmarkCloseFeatures.WINDOW) - 1);
            // Convert in reverse order so each predecessor is still a raw price.
            for (int t = size - 1; t > 0; t--) {
                values[t] = values[t] > 0 && values[t - 1] > 0
                        ? Math.log(values[t] / values[t - 1]) : Double.NaN;
            }
            for (int j = 0; j < i; j++) correlation.add(pearson(series[j], values));
        }
        return new Extra(momentum.value(), trend.value(), correlation.value());
    }

    private static double pearson(double[] x, double[] y) {
        // Pairwise complete returns only. Slot 0 has no predecessor in this window.
        int count = 0;
        double meanX = 0, meanY = 0, xx = 0, yy = 0, xy = 0;
        for (int t = 1; t < x.length; t++) {
            if (!Double.isFinite(x[t]) || !Double.isFinite(y[t])) continue;
            count++;
            double dx = x[t] - meanX, dy = y[t] - meanY;
            meanX += dx / count;
            meanY += dy / count;
            xx += dx * (x[t] - meanX);
            yy += dy * (y[t] - meanY);
            xy += dx * (y[t] - meanY);
        }
        return count >= MIN_PAIRS && xx > 0 && yy > 0 ? xy / Math.sqrt(xx * yy) : Double.NaN;
    }
}
