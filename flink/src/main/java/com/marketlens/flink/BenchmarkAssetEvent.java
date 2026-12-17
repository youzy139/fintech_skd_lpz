package com.marketlens.flink;

/** Isolated benchmark-only point event. Never accepted by the historical replay source. */
public class BenchmarkAssetEvent {
    public int schemaVersion;
    public String eventType;
    public String eventId;
    public String runId;
    public int cycle;
    public String code;
    public String eventDate;
    public double value;
    public Double logReturn;
    public Integer sampleCount;

    public BenchmarkAssetEvent() {}
}
