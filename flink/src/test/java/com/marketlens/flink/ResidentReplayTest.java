package com.marketlens.flink;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ResidentReplayTest {
    private static final String FIRST = "a".repeat(32);
    private static final String SECOND = "b".repeat(32);
    private static final String PREFIX = "marketlens.resident." + FIRST + ".";

    private void validate(String session, String other, String input, String output, String late, String group) {
        DailyWindowJob.validateResident(session, FIRST, other, input, output, late, group);
    }

    @Test
    void acceptsDistinctIsolatedRunsOnly() {
        String session = "rt-resident-v1";
        String group = "marketlens-flink-" + FIRST;
        String input = PREFIX + "in", output = PREFIX + "out", late = PREFIX + "late";
        validate(session, SECOND, input, output, late, group);
        for (String invalid : new String[]{FIRST, "short", "", "M".repeat(32)}) {
            assertThrows(IllegalArgumentException.class, () -> validate(session, invalid, input, output, late, group));
        }
        assertThrows(IllegalArgumentException.class, () -> validate("replay", SECOND, input, output, late, group));
        assertThrows(IllegalArgumentException.class, () -> validate(session, SECOND, "shared", output, late, group));
        assertThrows(IllegalArgumentException.class, () -> validate(session, SECOND, input, "shared", late, group));
        assertThrows(IllegalArgumentException.class, () -> validate(session, SECOND, input, output, "shared", group));
        assertThrows(IllegalArgumentException.class, () -> validate(session, SECOND, input, output, late, "shared"));
    }
}
