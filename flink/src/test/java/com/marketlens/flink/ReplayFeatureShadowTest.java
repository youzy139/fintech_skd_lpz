package com.marketlens.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ReplayFeatureShadowTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    private JsonNode output(String history) throws Exception {
        String input = """
                {"schema_version":1,"event_type":"market.replay.day.v1","event_id":"a",
                 "session_id":"s","run_id":"r","event_time":"2024-01-03","payload":{"observations":[
                    {"code":"C","value":110,"event_date":"2024-01-03"},
                    {"code":"Y","value":30,"event_date":"2024-01-03"}],
                    "shadow_context":%s}}
                """.formatted(JSON.writeValueAsString("{\"codes\":[\"C\"],\"history\":" + history + "}"));
        MarketDayEvent event = new MarketDayEventDeserializer().deserialize(input.getBytes());
        JsonNode result = JSON.readTree(new ReplayFeatureShadow().map(event));
        assertFalse(result.get("payload").has("shadow_context"));
        assertEquals(2, result.get("payload").get("observations").size());
        assertEquals("a", result.get("event_id").asText());
        return result.get("shadow_features");
    }

    @Test
    void onlyClosePricesEnterTheSixColumns() throws Exception {
        JsonNode features = output("[{\"date\":\"2024-01-02\",\"prices\":{\"C\":100}}]");
        assertEquals(6, features.size());
        assertEquals(1, features.get("sample_count").asInt());
        assertEquals(Math.log(1.1), features.get("market_return").asDouble(), 1e-12);
        assertTrue(features.get("correlation").isNull());
    }

    @Test
    void rejectsFutureMisorderedAndForeignHistoryWithoutLosingWindow() throws Exception {
        String prior = "{\"date\":\"2024-01-02\",\"prices\":{\"C\":100}}";
        assertTrue(output("[" + prior + "," + prior + "]").isNull());
        assertTrue(output("[" + prior.replace("01-02", "01-04") + "]").isNull());
        assertTrue(output("[" + prior.replace("01-02", "01-03") + "]").isNull());
        assertTrue(output("[" + prior.replace("C", "Y") + "]").isNull());
    }
}
