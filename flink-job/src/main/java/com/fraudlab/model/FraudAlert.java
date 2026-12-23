package com.fraudlab.model;

import com.fasterxml.jackson.annotation.JsonProperty;

public class FraudAlert {
    @JsonProperty("alert_id")
    public String alertId;

    @JsonProperty("card_id")
    public String cardId;

    @JsonProperty("transaction_id")
    public String transactionId;

    @JsonProperty("rule")
    public String rule;

    @JsonProperty("reason")
    public String reason;

    @JsonProperty("amount_minor")
    public long amountMinor;

    @JsonProperty("country")
    public String country;

    @JsonProperty("event_time_ms")
    public long eventTimeMs;

    public FraudAlert() {}

    public FraudAlert(
            String alertId,
            String cardId,
            String transactionId,
            String rule,
            String reason,
            long amountMinor,
            String country,
            long eventTimeMs) {
        this.alertId = alertId;
        this.cardId = cardId;
        this.transactionId = transactionId;
        this.rule = rule;
        this.reason = reason;
        this.amountMinor = amountMinor;
        this.country = country;
        this.eventTimeMs = eventTimeMs;
    }
}
