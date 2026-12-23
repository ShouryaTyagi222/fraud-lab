package com.fraudlab;

import com.fraudlab.model.FraudAlert;
import com.fraudlab.model.FraudRule;
import com.fraudlab.model.Transaction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;

/**
 * Stateful fraud detector keyed by card_id.
 *
 * Uses two kinds of Flink state:
 * - Keyed state: per-card recent timestamps, probe count, and last country.
 * - Broadcast state: live thresholds pushed from the fraud-rules topic.
 */
public class FraudDetector
        extends KeyedBroadcastProcessFunction<String, Transaction, FraudRule, FraudAlert> {

    public static final MapStateDescriptor<String, FraudRule> RULES_STATE_DESC =
            new MapStateDescriptor<>("fraud-rules", String.class, FraudRule.class);

    private transient ListState<Long> recentTimestamps;
    private transient ListState<Long> recentProbeTimestamps;
    private transient ValueState<Transaction> lastTransaction;

    @Override
    public void open(Configuration parameters) {
        recentTimestamps = getRuntimeContext().getListState(
                new ListStateDescriptor<>("recent-timestamps", Long.class));
        recentProbeTimestamps = getRuntimeContext().getListState(
                new ListStateDescriptor<>("recent-probe-timestamps", Long.class));
        lastTransaction = getRuntimeContext().getState(
                new ValueStateDescriptor<>("last-transaction", Transaction.class));
    }

    @Override
    public void processBroadcastElement(
            FraudRule rule, Context ctx, Collector<FraudAlert> out) throws Exception {
        ctx.getBroadcastState(RULES_STATE_DESC).put(FraudRule.DEFAULT_KEY, rule);
    }

    @Override
    public void processElement(
            Transaction tx, ReadOnlyContext ctx, Collector<FraudAlert> out) throws Exception {
        FraudRule rule = activeRule(ctx.getBroadcastState(RULES_STATE_DESC));

        checkVelocity(tx, rule, out);
        checkCardTesting(tx, rule, out);
        checkImpossibleTravel(tx, rule, out);
    }

    private FraudRule activeRule(ReadOnlyBroadcastState<String, FraudRule> state) throws Exception {
        FraudRule configured = state.get(FraudRule.DEFAULT_KEY);
        return configured != null ? configured : new FraudRule();
    }

    private void checkVelocity(Transaction tx, FraudRule rule, Collector<FraudAlert> out)
            throws Exception {
        long cutoff = tx.eventTimeMs - rule.velocityWindowMs;
        List<Long> kept = new ArrayList<>();
        for (Long ts : recentTimestamps.get()) {
            if (ts >= cutoff) {
                kept.add(ts);
            }
        }
        kept.add(tx.eventTimeMs);
        recentTimestamps.update(kept);

        if (kept.size() == rule.velocityMaxCount) {
            emit(tx, "velocity",
                    kept.size() + " purchases within " + (rule.velocityWindowMs / 1000) + "s",
                    out);
        }
    }

    private void checkCardTesting(Transaction tx, FraudRule rule, Collector<FraudAlert> out)
            throws Exception {
        long cutoff = tx.eventTimeMs - rule.cardTestingWindowMs;
        List<Long> probes = new ArrayList<>();
        for (Long ts : recentProbeTimestamps.get()) {
            if (ts >= cutoff) {
                probes.add(ts);
            }
        }

        if (tx.amountMinor <= rule.cardTestingProbeMaxMinor) {
            probes.add(tx.eventTimeMs);
            recentProbeTimestamps.update(probes);
            return;
        }

        if (tx.amountMinor >= rule.cardTestingLargeMinMinor
                && probes.size() >= rule.cardTestingProbeCount) {
            emit(tx, "card_testing",
                    probes.size() + " small probes followed by " + tx.amountMinor + " minor units",
                    out);
            recentProbeTimestamps.clear();
        } else {
            recentProbeTimestamps.update(probes);
        }
    }

    private void checkImpossibleTravel(Transaction tx, FraudRule rule, Collector<FraudAlert> out)
            throws Exception {
        Transaction previous = lastTransaction.value();
        if (previous != null
                && !previous.country.equals(tx.country)
                && Math.abs(tx.eventTimeMs - previous.eventTimeMs) <= rule.impossibleTravelWindowMs) {
            long gapSeconds = Math.abs(tx.eventTimeMs - previous.eventTimeMs) / 1000;
            emit(tx, "impossible_travel",
                    previous.country + " -> " + tx.country + " in " + gapSeconds + "s",
                    out);
        }
        if (previous == null || tx.eventTimeMs >= previous.eventTimeMs) {
            lastTransaction.update(tx);
        }
    }

    private static void emit(
            Transaction tx, String ruleName, String reason, Collector<FraudAlert> out) {
        // Deterministic alert_id so Temporal can deduplicate if an alert is redelivered.
        String alertId = ruleName + ":" + tx.transactionId;
        out.collect(new FraudAlert(
                alertId,
                tx.cardId,
                tx.transactionId,
                ruleName,
                reason,
                tx.amountMinor,
                tx.country,
                tx.eventTimeMs));
    }
}
