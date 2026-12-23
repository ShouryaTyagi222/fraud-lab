package com.fraudlab;

import com.fraudlab.model.FraudAlert;
import com.fraudlab.model.FraudRule;
import com.fraudlab.model.Transaction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FraudDetectorTest {

    private static final long T0 = 1_800_000_000_000L;

    private static Transaction tx(String id, String card, long amount, String country, long time) {
        return new Transaction(id, card, "merchant-001", amount, "USD", country, time);
    }

    @Test
    void detectsCardTesting() throws Exception {
        try (var harness = newHarness()) {
            harness.processElement(new StreamRecord<>(tx("t1", "card-1", 100, "US", T0)));
            harness.processElement(new StreamRecord<>(tx("t2", "card-1", 150, "US", T0 + 5_000)));
            harness.processElement(new StreamRecord<>(tx("t3", "card-1", 99, "US", T0 + 10_000)));
            harness.processElement(new StreamRecord<>(tx("t4", "card-1", 120_000, "US", T0 + 15_000)));

            List<FraudAlert> alerts = harness.extractOutputValues();
            assertEquals(1, alerts.size());
            assertEquals("card_testing", alerts.get(0).rule);
            assertEquals("card_testing:t4", alerts.get(0).alertId);
        }
    }

    @Test
    void detectsVelocity() throws Exception {
        try (var harness = newHarness()) {
            for (int i = 0; i < 6; i++) {
                harness.processElement(new StreamRecord<>(
                        tx("v" + i, "card-2", 2_000, "IN", T0 + i * 1_000L)));
            }

            List<FraudAlert> alerts = harness.extractOutputValues();
            assertEquals(1, alerts.size());
            assertEquals("velocity", alerts.get(0).rule);
        }
    }

    @Test
    void detectsImpossibleTravel() throws Exception {
        try (var harness = newHarness()) {
            harness.processElement(new StreamRecord<>(tx("tr1", "card-3", 5_000, "IN", T0)));
            harness.processElement(new StreamRecord<>(tx("tr2", "card-3", 5_000, "US", T0 + 300_000)));

            List<FraudAlert> alerts = harness.extractOutputValues();
            assertEquals(1, alerts.size());
            assertEquals("impossible_travel", alerts.get(0).rule);
        }
    }

    @Test
    void appliesLiveBroadcastRuleUpdate() throws Exception {
        try (var harness = newHarness()) {
            FraudRule stricter = new FraudRule();
            stricter.velocityMaxCount = 2;
            harness.processBroadcastElement(new StreamRecord<>(stricter));

            harness.processElement(new StreamRecord<>(tx("r1", "card-4", 1_000, "DE", T0)));
            harness.processElement(new StreamRecord<>(tx("r2", "card-4", 1_000, "DE", T0 + 1_000)));

            List<FraudAlert> alerts = harness.extractOutputValues();
            assertEquals(1, alerts.size());
            assertEquals("velocity", alerts.get(0).rule);
        }
    }

    private KeyedBroadcastOperatorTestHarness<String, Transaction, FraudRule, FraudAlert> newHarness()
            throws Exception {
        var harness = ProcessFunctionTestHarnesses.forKeyedBroadcastProcessFunction(
                new FraudDetector(),
                tx -> tx.cardId,
                Types.STRING,
                FraudDetector.RULES_STATE_DESC);
        harness.open();
        return harness;
    }
}
