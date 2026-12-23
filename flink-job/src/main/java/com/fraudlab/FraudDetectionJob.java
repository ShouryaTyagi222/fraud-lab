package com.fraudlab;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fraudlab.model.FraudAlert;
import com.fraudlab.model.FraudRule;
import com.fraudlab.model.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

public class FraudDetectionJob {
    private static final String TRANSACTIONS_TOPIC = "transactions";
    private static final String RULES_TOPIC = "fraud-rules";
    private static final String ALERTS_TOPIC = "fraud-alerts";
    private static final String DLQ_TOPIC = "transactions-dlq";
    private static final OutputTag<String> DLQ_TAG = new OutputTag<>("dlq") {};

    public static void main(String[] args) throws Exception {
        String bootstrapServers = parseBootstrapServers(args);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> txSource = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(TRANSACTIONS_TOPIC)
                .setGroupId("flink-fraud-detector")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSource<String> rulesSource = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(RULES_TOPIC)
                .setGroupId("flink-fraud-rules")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Parse JSON and route malformed events to the dead-letter topic.
        SingleOutputStreamOperator<Transaction> parsed = env
                .fromSource(txSource, WatermarkStrategy.noWatermarks(), "transactions-source")
                .process(new ParseTransaction())
                .name("parse-transactions");

        DataStream<Transaction> transactions = parsed.assignTimestampsAndWatermarks(
                WatermarkStrategy.<Transaction>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((tx, ts) -> tx.eventTimeMs)
                        .withIdleness(Duration.ofSeconds(15)));

        BroadcastStream<FraudRule> rulesBroadcast = env
                .fromSource(rulesSource, WatermarkStrategy.noWatermarks(), "rules-source")
                .process(new ParseRule())
                .name("parse-rules")
                .broadcast(FraudDetector.RULES_STATE_DESC);

        DataStream<FraudAlert> alerts = transactions
                .keyBy(tx -> tx.cardId)
                .connect(rulesBroadcast)
                .process(new FraudDetector())
                .name("fraud-detector");

        KafkaSink<FraudAlert> alertsSink = KafkaSink.<FraudAlert>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.<FraudAlert>builder()
                        .setTopic(ALERTS_TOPIC)
                        .setKeySerializationSchema(alert -> alert.cardId.getBytes(StandardCharsets.UTF_8))
                        .setValueSerializationSchema(new JsonSerializer<>())
                        .build())
                // Alerts become visible to read_committed consumers only once
                // the checkpoint that covers them succeeds.
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix("fraud-alerts")
                // Must stay below the broker's 15 minute transaction.max.timeout.ms.
                .setProperty("transaction.timeout.ms", "600000")
                .build();

        KafkaSink<String> dlqSink = KafkaSink.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(DLQ_TOPIC)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        alerts.sinkTo(alertsSink).name("fraud-alerts-sink");
        parsed.getSideOutput(DLQ_TAG).sinkTo(dlqSink).name("dlq-sink");

        env.execute("Fraud Detection Job");
    }

    private static String parseBootstrapServers(String[] args) {
        for (int i = 0; i < args.length - 1; i++) {
            if ("--bootstrap-servers".equals(args[i])) {
                return args[i + 1];
            }
        }
        return "fraud-kafka-bootstrap.kafka.svc.cluster.local:9092";
    }

    private static class ParseTransaction extends ProcessFunction<String, Transaction> {
        private transient ObjectMapper mapper;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            mapper = new ObjectMapper();
        }

        @Override
        public void processElement(String raw, Context ctx, Collector<Transaction> out) {
            try {
                Transaction tx = mapper.readValue(raw, Transaction.class);
                if (tx.isValid()) {
                    out.collect(tx);
                } else {
                    ctx.output(DLQ_TAG, raw);
                }
            } catch (Exception e) {
                ctx.output(DLQ_TAG, raw);
            }
        }
    }

    private static class ParseRule extends ProcessFunction<String, FraudRule> {
        private transient ObjectMapper mapper;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            mapper = new ObjectMapper();
        }

        @Override
        public void processElement(String raw, Context ctx, Collector<FraudRule> out) {
            try {
                out.collect(mapper.readValue(raw, FraudRule.class));
            } catch (Exception ignored) {
                // Ignore malformed rule updates so a bad message never crashes the job.
            }
        }
    }

    private static class JsonSerializer<T>
            implements org.apache.flink.api.common.serialization.SerializationSchema<T> {
        private transient ObjectMapper mapper;

        @Override
        public byte[] serialize(T element) {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            try {
                return mapper.writeValueAsBytes(element);
            } catch (Exception e) {
                throw new RuntimeException("Failed to serialize JSON", e);
            }
        }
    }
}
