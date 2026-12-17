package com.marketlens.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.MapFunction;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;

/** Stateless after the normal daily window. A late window cannot see later prices. */
final class ReplayFeatureShadow implements MapFunction<MarketDayEvent, String> {
    static final ObjectMapper JSON = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);

    @Override
    public String map(MarketDayEvent event) throws IOException {
        ObjectNode result = JSON.valueToTree(event);
        try {
            result.set("shadow_features", calculate(event));
        } catch (IOException | RuntimeException invalid) {
            // A bad optional context must not replace or drop the ordinary window.
            result.putNull("shadow_features");
        }
        return JSON.writeValueAsString(result);
    }

    static ObjectNode calculate(MarketDayEvent event) throws IOException {
        JsonNode context = JSON.readTree(event.payload.shadowContext);
        HashSet<String> close = new HashSet<>();
        ArrayList<MarketDayEvent> rows = readHistory(event, context, close);
        return append(event, close, rows);
    }

    static ArrayList<MarketDayEvent> readHistory(MarketDayEvent event, JsonNode context, HashSet<String> close) {
        JsonNode history = context.required("history");
        JsonNode codes = context.required("codes");
        if (!history.isArray() || history.size() > RollingCloseFeatures.LOOKBACK || !codes.isArray()) {
            throw new IllegalArgumentException("Invalid shadow context");
        }
        for (JsonNode code : codes) {
            if (!code.isTextual() || !close.add(code.textValue())) throw new IllegalArgumentException("Bad code");
        }
        LocalDate date = LocalDate.parse(event.eventTime);
        ArrayList<MarketDayEvent> rows = new ArrayList<>();
        for (JsonNode row : history) {
            String stamp = row.required("date").asText();
            JsonNode prices = row.required("prices");
            if (!LocalDate.parse(stamp).isBefore(date) || !prices.isObject() || prices.isEmpty()
                    || (!rows.isEmpty() && !LocalDate.parse(stamp).isAfter(LocalDate.parse(rows.get(rows.size() - 1).eventTime)))) {
                throw new IllegalArgumentException("Invalid historical panel");
            }
            MarketDayEvent panel = panel(stamp);
            prices.fields().forEachRemaining(pair -> {
                AssetObservation item = new AssetObservation();
                item.eventDate = stamp;
                item.code = pair.getKey();
                item.value = pair.getValue().asDouble();
                if (!close.contains(item.code) || !pair.getValue().isNumber() || !Double.isFinite(item.value)) {
                    throw new IllegalArgumentException("Invalid close");
                }
                panel.payload.observations.add(item);
            });
            rows.add(panel);
        }
        return rows;
    }

    static ObjectNode append(MarketDayEvent event, HashSet<String> close, ArrayList<MarketDayEvent> rows) {
        MarketDayEvent today = panel(event.eventTime);
        for (AssetObservation item : event.payload.observations) {
            if (close.contains(item.code)) today.payload.observations.add(item);
        }
        if (today.payload.observations.isEmpty()) return JSON.createObjectNode();
        rows.add(today);
        double[] returns = new double[BenchmarkCloseFeatures.WINDOW];
        Arrays.fill(returns, Double.NaN);
        BenchmarkCloseFeatures.Features features = null;
        MarketDayEvent previous = null;
        for (MarketDayEvent row : rows) {
            features = BenchmarkCloseFeatures.advanceClose(previous, row, returns);
            previous = row;
        }
        ObjectNode columns = JSON.valueToTree(features);
        columns.setAll((ObjectNode) JSON.valueToTree(RollingCloseFeatures.compute(rows)));
        return columns;
    }

    private static MarketDayEvent panel(String date) {
        MarketDayEvent row = new MarketDayEvent();
        row.source = "replay.shadow.close.v1";
        row.eventTime = date;
        row.payload = new MarketDayEvent.Payload();
        row.payload.observations = new ArrayList<>();
        return row;
    }
}
