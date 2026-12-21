package com.marketlens.flink;

import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.Serializable;
import java.util.Arrays;

/** One preview day over a fixed prefix of 60 global close dates. */
final class IncrementalClose implements Serializable {
    private static final int DAYS = RollingCloseFeatures.LOOKBACK;
    private static final int WINDOW = BenchmarkCloseFeatures.WINDOW;
    private final double[] lag, prior, trailing, market, current, momentum, trend;
    private final Pair[][] pairs;
    private final Mean correlations = new Mean();

    /** Compensated running sum permits replacing a single pair without rescanning the matrix. */
    private static final class Mean implements Serializable {
        private double sum, error;
        private int count;

        void change(double value, int sign) {
            if (Double.isNaN(value)) return;
            if (!Double.isFinite(value)) throw new ArithmeticException("Invalid feature");
            double delta = sign * value - error;
            double next = sum + delta;
            error = (next - sum) - delta;
            sum = next;
            count += sign;
            if (count == 0) sum = error = 0;
        }

        double value() {
            return count == 0 ? Double.NaN : sum / count;
        }
    }

    /** Welford statistics through yesterday. Preview observations never enter the prefix. */
    private static final class Pair implements Serializable {
        private int n;
        private double mx, my, xx, yy, xy;

        void add(double x, double y) {
            if (!Double.isFinite(x) || !Double.isFinite(y)) return;
            n++;
            double dx = x - mx, dy = y - my;
            mx += dx / n;
            my += dy / n;
            xx += dx * (x - mx);
            yy += dy * (y - my);
            xy += dx * (y - my);
        }

        double with(double x, double y) {
            int count = n;
            double vx = xx, vy = yy, cross = xy;
            if (Double.isFinite(x) && Double.isFinite(y)) {
                count++;
                double dx = x - mx, dy = y - my;
                double rx = x - (mx + dx / count), ry = y - (my + dy / count);
                vx += dx * rx;
                vy += dy * ry;
                cross += dx * ry;
            }
            return count >= 20 && vx > 0 && vy > 0 ? cross / Math.sqrt(vx * vy) : Double.NaN;
        }
    }

    private static double[] empty(int size) {
        double[] values = new double[size];
        Arrays.fill(values, Double.NaN);
        return values;
    }

    private static double logReturn(double price, double previous) {
        return price > 0 && previous > 0 ? Math.log(price / previous) : Double.NaN;
    }

    IncrementalClose(double[][] rows) {
        if (rows.length != DAYS) throw new IllegalArgumentException("Expected 60 global price dates");
        lag = rows[0].clone();
        prior = rows[DAYS - 1].clone();
        int size = lag.length;
        trailing = new double[size];
        current = empty(size);
        momentum = empty(size);
        trend = empty(size);
        market = empty(WINDOW);
        pairs = new Pair[size][];
        for (int i = 0; i < size; i++) {
            pairs[i] = new Pair[i];
            for (int j = 0; j < i; j++) pairs[i][j] = new Pair();
        }
        double[] returns = new double[size];
        for (int t = 1; t < DAYS; t++) {
            for (int i = 0; i < size; i++) {
                returns[i] = logReturn(rows[t][i], rows[t - 1][i]);
                for (int j = 0; j < i; j++) pairs[i][j].add(returns[j], returns[i]);
            }
            // A missing price propagates through the full trend window.
            if (t >= DAYS - WINDOW + 1) {
                for (int i = 0; i < size; i++) trailing[i] += rows[t][i];
                market[t - (DAYS - WINDOW + 1)] = mean(returns).value();
            }
        }
        for (Pair[] row : pairs) {
            for (Pair pair : row) correlations.change(pair.with(Double.NaN, Double.NaN), 1);
        }
    }

    private static Mean mean(double[] values) {
        Mean result = new Mean();
        for (double value : values) result.change(value, 1);
        return result;
    }

    private void updatePairs(int i, int sign) {
        for (int j = 0; j < current.length; j++) {
            if (j == i) continue;
            int first = Math.min(i, j), last = Math.max(i, j);
            correlations.change(pairs[last][first].with(current[first], current[last]), sign);
        }
    }

    void update(int i, double price) {
        updatePairs(i, -1);
        current[i] = logReturn(price, prior[i]);
        updatePairs(i, 1);
        momentum[i] = price / lag[i] - 1;
        trend[i] = price / ((trailing[i] + price) / WINDOW) - 1;
    }

    private static void put(ObjectNode result, String name, double value) {
        if (Double.isNaN(value)) result.putNull(name);
        else if (Double.isFinite(value)) result.put(name, value);
        else throw new ArithmeticException("Non-finite " + name);
    }

    ObjectNode features() {
        Mean daily = mean(current);
        market[WINDOW - 1] = daily.value();
        double average = Arrays.stream(market).average().orElseThrow();
        double squares = Arrays.stream(market).map(r -> (r - average) * (r - average)).sum();
        ObjectNode result = ReplayFeatureShadow.JSON.createObjectNode();
        result.put("sample_count", daily.count);
        put(result, "market_return", daily.value());
        put(result, "volatility", Math.sqrt(squares / (WINDOW - 1)) * Math.sqrt(252));
        put(result, "momentum", mean(momentum).value());
        put(result, "trend", mean(trend).value());
        put(result, "correlation", correlations.value());
        return result;
    }
}
