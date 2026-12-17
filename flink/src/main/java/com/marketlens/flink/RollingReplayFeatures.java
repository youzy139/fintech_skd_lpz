package com.marketlens.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;

/** Downstream of the existing event-time window, keyed by the isolated run. */
public class RollingReplayFeatures extends RichMapFunction<MarketDayEvent, String> {
    public static class History {
        public String session;
        public String run;
        public String through;
        public String[] codes;
        public MarketDayEvent[] panels;
    }

    private transient ValueState<History> history;

    @Override
    public void open(OpenContext context) {
        history = getRuntimeContext().getState(new ValueStateDescriptor<>("replay-history-v1", History.class));
    }

    @Override
    public String map(MarketDayEvent event) throws Exception {
        return JSON.writeValueAsString(compute(event));
    }

    final ObjectNode compute(MarketDayEvent event) throws Exception {
        ObjectNode result = JSON.valueToTree(event);
        // State I/O failures must fail the job. Only invalid optional features
        // can fall back to the ordinary window and the Python reference.
        History prior = history.value();
        History next;
        try {
            next = advance(prior, event, result);
        } catch (IOException | RuntimeException invalid) {
            next = null;
        }
        if (next == null) result.putNull("shadow_features");
        else history.update(next);
        return result;
    }

    static History advance(History prior, MarketDayEvent event, ObjectNode result) throws IOException {
        JsonNode context = JSON.readTree(event.payload.shadowContext);
        if (context == null || !context.path("rolling").isInt() || context.get("rolling").intValue() != 1) return null;
        LocalDate date = LocalDate.parse(event.eventTime);
        if (prior != null && (!event.sessionId.equals(prior.session) || !event.runId.equals(prior.run)
                || !date.isAfter(LocalDate.parse(prior.through)))) return null;

        HashSet<String> close = new HashSet<>();
        ArrayList<MarketDayEvent> rows;
        History next = new History();
        if (context.has("previous")) {
            if (prior == null || !prior.through.equals(context.path("previous").textValue())
                    || context.has("codes") || context.has("history")) return null;
            next.codes = prior.codes;
            close.addAll(Arrays.asList(prior.codes));
            rows = new ArrayList<>(Arrays.asList(prior.panels));
        } else {
            // The first input after a resume can carry a fresh prefix. Never
            // rewind a restored state when buffered windows are delivered again.
            rows = ReplayFeatureShadow.readHistory(event, context, close);
            next.codes = close.toArray(String[]::new);
        }
        result.set("shadow_features", ReplayFeatureShadow.append(event, close, rows));
        if (rows.size() > RollingCloseFeatures.LOOKBACK) rows.remove(0);
        next.session = event.sessionId;
        next.run = event.runId;
        next.through = event.eventTime;
        next.panels = rows.toArray(MarketDayEvent[]::new);
        return next;
    }
}
