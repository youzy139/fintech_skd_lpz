package com.marketlens.flink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/** Close-only, one ordered panel per day. Never interpret replay yield observations as prices. */
final class BenchmarkCloseFeatures extends RichMapFunction<MarketDayEvent, String> {
    private static final ObjectMapper JSON = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    static final int WINDOW = 20;
    private final boolean full;
    private transient ListState<MarketDayEvent> panels;
    private transient ValueState<MarketDayEvent> previous;
    private transient ValueState<double[]> returns;

    BenchmarkCloseFeatures(boolean full) {
        this.full = full;
    }

    static void requireIsolated(String session, String run, String input, String output, String late) {
        String prefix = "marketlens.rt." + run + ".";
        if (!"rt-close-v1".equals(session) || !run.matches("[a-f0-9]{32}")
                || !input.equals(prefix + "input") || !output.equals(prefix + "output")
                || !late.equals(prefix + "late")) {
            throw new IllegalArgumentException("Expected isolated close benchmark topics");
        }
    }

    @Override
    public void open(OpenContext context) {
        if (full) {
            panels = getRuntimeContext().getListState(new ListStateDescriptor<>("close-panels", MarketDayEvent.class));
        } else {
            previous = getRuntimeContext().getState(new ValueStateDescriptor<>("previous-panel", MarketDayEvent.class));
        }
        returns = getRuntimeContext().getState(new ValueStateDescriptor<>("market-returns", double[].class));
    }

    record Features(Double marketReturn, int sampleCount, Double volatility) {}

    static Features advance(MarketDayEvent before, MarketDayEvent current, double[] history) {
        if (!"synthetic.close.v1".equals(current.source) && !"competition.close.v1".equals(current.source)) {
            throw new IllegalArgumentException("Only benchmark close panels are supported");
        }
        return advanceClose(before, current, history);
    }

    static Features advanceClose(MarketDayEvent before, MarketDayEvent current, double[] history) {
        Map<String, Double> prior = new HashMap<>();
        if (before != null) {
            if (!current.source.equals(before.source)
                    || !LocalDate.parse(current.eventTime).isAfter(LocalDate.parse(before.eventTime))) {
                throw new IllegalArgumentException("Out-of-order panel in close benchmark");
            }
            for (AssetObservation item : before.payload.observations) prior.put(item.code, item.value);
        }
        int count = 0;
        double sum = 0;
        for (AssetObservation item : current.payload.observations) {
            Double last = prior.get(item.code);
            if (last != null && last > 0 && item.value > 0) {
                sum += Math.log(item.value / last);
                count++;
            }
        }
        System.arraycopy(history, 1, history, 0, WINDOW - 1);
        history[WINDOW - 1] = count == 0 ? Double.NaN : sum / count;
        Double volatility = null;
        double mean = Arrays.stream(history).average().orElseThrow();
        if (Double.isFinite(mean)) {
            double squares = Arrays.stream(history).map(x -> (x - mean) * (x - mean)).sum();
            volatility = Math.sqrt(squares / (WINDOW - 1)) * Math.sqrt(252);
        }
        return new Features(count == 0 ? null : sum / count, count, volatility);
    }

    @Override
    public String map(MarketDayEvent panel) throws Exception {
        long start = System.nanoTime();
        double[] history = returns.value();
        if (history == null) {
            history = new double[WINDOW];
            Arrays.fill(history, Double.NaN);
        }
        Features features;
        RollingCloseFeatures.Extra extra = null;
        if (full) {
            ArrayList<MarketDayEvent> rows = new ArrayList<>(RollingCloseFeatures.LOOKBACK + 1);
            panels.get().forEach(rows::add);
            features = advance(rows.isEmpty() ? null : rows.get(rows.size() - 1), panel, history);
            rows.add(panel);
            extra = RollingCloseFeatures.compute(rows);
            if (rows.size() > RollingCloseFeatures.LOOKBACK) rows.remove(0);
            panels.update(rows);
        } else {
            features = advance(previous.value(), panel, history);
            previous.update(panel);
        }
        returns.update(history);
        long elapsed = System.nanoTime() - start;
        ObjectNode result = JSON.valueToTree(panel);
        ObjectNode columns = JSON.valueToTree(features);
        if (extra != null) columns.setAll((ObjectNode) JSON.valueToTree(extra));
        result.set("features", columns);
        result.put("compute_ns", elapsed);
        return JSON.writeValueAsString(result);
    }
}
