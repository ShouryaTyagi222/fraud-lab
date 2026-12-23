package com.fraudlab.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

@JsonIgnoreProperties(ignoreUnknown = false)
public class Transaction {
    @JsonProperty("transaction_id")
    public String transactionId;

    @JsonProperty("card_id")
    public String cardId;

    @JsonProperty("merchant_id")
    public String merchantId;

    @JsonProperty("amount_minor")
    public long amountMinor;

    @JsonProperty("currency")
    public String currency;

    @JsonProperty("country")
    public String country;

    @JsonProperty("event_time_ms")
    public long eventTimeMs;

    public Transaction() {}

    public Transaction(
            String transactionId,
            String cardId,
            String merchantId,
            long amountMinor,
            String currency,
            String country,
            long eventTimeMs) {
        this.transactionId = transactionId;
        this.cardId = cardId;
        this.merchantId = merchantId;
        this.amountMinor = amountMinor;
        this.currency = currency;
        this.country = country;
        this.eventTimeMs = eventTimeMs;
    }

    public boolean isValid() {
        return transactionId != null && !transactionId.isBlank()
                && cardId != null && !cardId.isBlank()
                && merchantId != null && !merchantId.isBlank()
                && amountMinor > 0
                && currency != null && currency.length() == 3
                && country != null && country.length() == 2
                && eventTimeMs > 0;
    }
}
