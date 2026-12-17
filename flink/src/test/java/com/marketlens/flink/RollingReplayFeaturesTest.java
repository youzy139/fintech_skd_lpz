package com.marketlens.flink;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.ArrayList;

import static com.marketlens.flink.ReplayFeatureShadow.JSON;
import static com.marketlens.flink.RollingReplayFeatures.advance;
import static org.junit.jupiter.api.Assertions.*;

class RollingReplayFeaturesTest {
    private static MarketDayEvent event(int index, String code) {
        LocalDate date = LocalDate.of(2020, 1, 1).plusDays(index);
        MarketDayEvent event = new MarketDayEvent();
        event.sessionId = "s";
        event.runId = "r";
        event.eventTime = date.toString();
        event.payload = new MarketDayEvent.Payload();
        event.payload.observations = new ArrayList<>();
        AssetObservation item = new AssetObservation();
        item.eventDate = event.eventTime;
        item.code = code;
        item.value = 100 + index;
        event.payload.observations.add(item);
        event.payload.shadowContext = index == 0
                ? "{\"rolling\":1,\"codes\":[\"A\"],\"history\":[]}"
                : "{\"rolling\":1,\"previous\":\"" + date.minusDays(1) + "\"}";
        return event;
    }

    @Test
    void retainsOnlySixtyPriceDaysAndSkipsYieldDates() throws Exception {
        RollingReplayFeatures.History state = null;
        for (int i = 0; i <= 61; ++i) {
            ObjectNode result = JSON.createObjectNode();
            state = advance(state, event(i, i == 20 ? "yield" : "A"), result);
            assertNotNull(state);
            assertTrue(state.panels.length <= 60);
            if (i == 20) {
                assertTrue(result.get("shadow_features").isEmpty());
                assertEquals(20, state.panels.length);
            }
            if (i == 61) {
                assertEquals(0.61, result.get("shadow_features").get("momentum").doubleValue(), 1e-12);
                assertEquals("2020-01-02", state.panels[0].eventTime);
            }
        }
    }

    @Test
    void gapsDuplicatesAndForeignRunsCannotAdvanceOrRewindState() throws Exception {
        ObjectNode out = JSON.createObjectNode();
        var first = advance(null, event(0, "A"), out);
        assertNull(advance(null, event(1, "A"), out));
        assertNull(advance(first, event(2, "A"), out));
        assertNull(advance(first, event(0, "A"), out));
        var wrong = event(1, "A");
        wrong.runId = "other";
        assertNull(advance(first, wrong, out));
        wrong.runId = "r";
        wrong.sessionId = "other";
        assertNull(advance(first, wrong, out));
        var next = advance(first, event(1, "A"), out);
        assertEquals(1, first.panels.length);
        assertEquals(2, next.panels.length);
        assertNull(advance(next, event(0, "A"), out));
        assertEquals(Math.log(1.01), out.get("shadow_features").get("market_return").doubleValue(), 1e-12);
    }

    @Test
    void resumeSeedReplacesPrefixOnlyWhenItMovesForward() throws Exception {
        ObjectNode out = JSON.createObjectNode();
        var first = advance(null, event(0, "A"), out);
        var resumed = event(3, "A");
        resumed.payload.shadowContext = """
                {"rolling":1,"codes":["A"],"history":[{"date":"2020-01-03","prices":{"A":102}}]}
                """;
        var next = advance(first, resumed, out);
        assertEquals(2, next.panels.length);
        assertEquals("2020-01-03", next.panels[0].eventTime);
        assertNull(advance(next, resumed, out));
        assertNull(advance(next, event(2, "A"), out));
    }
}
