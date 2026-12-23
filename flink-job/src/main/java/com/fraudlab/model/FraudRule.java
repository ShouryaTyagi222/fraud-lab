package com.fraudlab.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

/** Dynamic thresholds delivered via the compacted fraud-rules Kafka topic. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class FraudRule {
    public static final String DEFAULT_KEY = "default";

    @JsonProperty("card_testing_probe_max_minor")
    public long cardTestingProbeMaxMinor = 200;

    @JsonProperty("card_testing_probe_count")
    public int cardTestingProbeCount = 3;

    @JsonProperty("card_testing_large_min_minor")
    public long cardTestingLargeMinMinor = 80_000;

    @JsonProperty("card_testing_window_ms")
    public long cardTestingWindowMs = 60_000;

    @JsonProperty("velocity_max_count")
    public int velocityMaxCount = 5;

    @JsonProperty("velocity_window_ms")
    public long velocityWindowMs = 10_000;

    @JsonProperty("impossible_travel_window_ms")
    public long impossibleTravelWindowMs = 30 * 60_000L;

    public FraudRule() {}
}
