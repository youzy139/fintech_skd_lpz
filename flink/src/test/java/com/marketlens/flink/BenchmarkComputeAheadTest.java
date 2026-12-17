package com.marketlens.flink;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class BenchmarkComputeAheadTest {
    @Test
    void rejectsComputeAheadWithoutBothChainingAndIsolation() {
        for (String[] options : new String[][]{
                {"--benchmarkComputeAhead", "true"},
                {"--benchmarkComputeAhead", "true", "--benchmarkSecondRun", "a".repeat(32),
                        "--benchmarkTransactionVisibility", "true"},
                {"--benchmarkComputeAhead", "true", "--benchmarkChainWindows", "true",
                        "--benchmarkTransactionVisibility", "true"},
                {"--benchmarkComputeAhead", "true", "--benchmarkChainWindows", "true",
                        "--benchmarkTransactionVisibility", "true", "--benchmarkSecondRun", "a".repeat(32),
                        "--sessionId", "live", "--runId", "b".repeat(32)}
        }) {
            assertThrows(IllegalArgumentException.class, () -> DailyWindowJob.main(options));
        }
    }

    @Test
    void serializedCandidatePreservesWindowBytesAndTimestamp() {
        String prefix = "marketlens.resident." + "f".repeat(32) + ".";
        String json = "{\"event_id\":\"test-\\u0022\",\"source\":\"\u884c\u60c5\",\"return\":-0.01230}";
        long watermark = 1587081599999L;
        var committed = DailyWindowJob.daySerializer(prefix + "out").serialize(json, null, watermark);
        var candidate = DailyWindowJob.daySerializer(prefix + "candidate").serialize(json, null, watermark);
        assertNotEquals(committed.topic(), candidate.topic());
        assertEquals(prefix + "candidate", candidate.topic());
        assertArrayEquals(json.getBytes(StandardCharsets.UTF_8), candidate.value());
        assertArrayEquals(committed.value(), candidate.value());
        assertEquals(committed.timestamp(), candidate.timestamp());
        assertEquals(watermark, candidate.timestamp().longValue());
    }
}
