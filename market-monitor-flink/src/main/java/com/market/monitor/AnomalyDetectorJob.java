package com.market.monitor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

// Reads depth updates from Kafka, aggregates ASK volume in time windows,
// and publishes anomaly alerts back to Kafka.
public class AnomalyDetectorJob {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    // Alert threshold for aggregated ASK volume per symbol/window.
    private static final double ALERT_THRESHOLD = readDoubleEnv("ALERT_THRESHOLD", 100.0);
    // Tumbling window size used for aggregation.
    private static final int ALERT_WINDOW_SECONDS = readIntEnv("ALERT_WINDOW_SECONDS", 5);

    // Kafka runtime configuration.
    private static final String KAFKA_BOOTSTRAP_SERVERS = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
    private static final String KAFKA_SOURCE_TOPIC = envOrDefault("KAFKA_SOURCE_TOPIC", "raw_orderbook_diff");
    private static final String KAFKA_ALERT_TOPIC = envOrDefault("KAFKA_ALERT_TOPIC", "anomaly_alerts");
    private static final String KAFKA_GROUP_ID = envOrDefault("KAFKA_GROUP_ID", "flink-anomaly-group");

    public static void main(String[] args) throws Exception {
        // Flink execution environment.
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Kafka source that reads raw Binance depth updates as JSON strings.
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setTopics(KAFKA_SOURCE_TOPIC)
                .setGroupId(KAFKA_GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        // Source stream without event-time watermarks (processing-time windows).
        DataStream<String> rawStream = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "Binance Kafka Source"
        );

        // Parse ASK volume per incoming event.
        DataStream<Tuple2<String, Double>> extractedAsks = rawStream
                .flatMap(new ParseAskVolumeFlatMapFunction())
                .returns(Types.TUPLE(Types.STRING, Types.DOUBLE));

        // Aggregate ASK volume by symbol in tumbling windows and create alerts.
        DataStream<Tuple2<String, String>> alertStream = extractedAsks
                .keyBy(new SymbolKeySelector())
                .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(ALERT_WINDOW_SECONDS)))
                .reduce(new SumAskVolumeReduceFunction(), new AlertWindowFunction(ALERT_THRESHOLD, ALERT_WINDOW_SECONDS));

        // Kafka sink that writes alert JSON to anomaly topic.
        KafkaSink<Tuple2<String, String>> alertSink = KafkaSink.<Tuple2<String, String>>builder()
                .setBootstrapServers(KAFKA_BOOTSTRAP_SERVERS)
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.<Tuple2<String, String>>builder()
                                .setTopic(KAFKA_ALERT_TOPIC)
                                .setKeySerializationSchema(tuple -> tuple.f0.getBytes(StandardCharsets.UTF_8))
                                .setValueSerializationSchema(tuple -> tuple.f1.getBytes(StandardCharsets.UTF_8))
                                .build()
                )
                .build();

        // Connect alert stream to sink.
        alertStream
                .sinkTo(alertSink)
                .name("Kafka Anomaly Alerts Sink");

        // Submit the job.
        env.execute("Binance Ask Anomaly Detector");
    }

    private static final class ParseAskVolumeFlatMapFunction implements FlatMapFunction<String, Tuple2<String, Double>> {
        @Override
        public void flatMap(String jsonString, Collector<Tuple2<String, Double>> out) {
            try {
                JsonNode node = OBJECT_MAPPER.readTree(jsonString);
                JsonNode symbolNode = node.get("symbol");
                JsonNode asksNode = node.get("asks");
                // Skip malformed or incomplete messages.
                if (symbolNode == null || symbolNode.asText().isBlank() || asksNode == null || !asksNode.isArray()) {
                    return;
                }

                double eventAskVolume = 0.0;
                for (JsonNode ask : asksNode) {
                    // Every ask level should look like [price, qty].
                    if (ask == null || !ask.isArray() || ask.size() < 2) {
                        continue;
                    }
                    try {
                        // Sum only quantity field for this MVP detector.
                        eventAskVolume += Double.parseDouble(ask.get(1).asText());
                    } catch (NumberFormatException ignored) {
                        // Ignore malformed numeric values and continue.
                    }
                }

                out.collect(Tuple2.of(symbolNode.asText(), eventAskVolume));
            } catch (Exception ignored) {
                // Ignore malformed JSON records and continue stream processing.
            }
        }
    }

    private static final class SymbolKeySelector implements KeySelector<Tuple2<String, Double>, String> {
        @Override
        public String getKey(Tuple2<String, Double> value) {
            // Key by symbol so each market is aggregated independently.
            return value.f0;
        }
    }

    private static final class SumAskVolumeReduceFunction implements ReduceFunction<Tuple2<String, Double>> {
        @Override
        public Tuple2<String, Double> reduce(Tuple2<String, Double> first, Tuple2<String, Double> second) {
            // Incrementally aggregate ASK volume within the window.
            return Tuple2.of(first.f0, first.f1 + second.f1);
        }
    }

    private static final class AlertWindowFunction extends ProcessWindowFunction<Tuple2<String, Double>, Tuple2<String, String>, String, TimeWindow> {
        private final double threshold;
        private final int windowSeconds;

        private AlertWindowFunction(double threshold, int windowSeconds) {
            this.threshold = threshold;
            this.windowSeconds = windowSeconds;
        }

        @Override
        public void process(
                String symbol,
                Context context,
                Iterable<Tuple2<String, Double>> elements,
                Collector<Tuple2<String, String>> out
        ) throws Exception {
            // Reduce guarantees a single aggregated element per window key.
            Tuple2<String, Double> aggregated = elements.iterator().next();
            if (aggregated.f1 <= threshold) {
                return;
            }

            // Build alert payload expected by notifier and DB writer.
            ObjectNode alertNode = OBJECT_MAPPER.createObjectNode();
            alertNode.put("id", UUID.randomUUID().toString());
            alertNode.put("symbol", symbol);
            alertNode.put("windowStart", Instant.ofEpochMilli(context.window().getStart()).toString());
            alertNode.put("windowEnd", Instant.ofEpochMilli(context.window().getEnd()).toString());
            alertNode.put("totalAskVolume", aggregated.f1);
            alertNode.put("notionalUsdt", aggregated.f1);
            alertNode.put("threshold", threshold);
            alertNode.put("suspiciousSide", "ASK");
            alertNode.put("score", threshold > 0 ? aggregated.f1 / threshold : 0.0);
            alertNode.put("description", String.format("High ask volume on %s in %ds window", symbol, windowSeconds));
            alertNode.put("createdAt", Instant.now().toString());

            // Key by symbol and send JSON as string.
            out.collect(Tuple2.of(symbol, OBJECT_MAPPER.writeValueAsString(alertNode)));
        }
    }

    private static String envOrDefault(String key, String fallback) {
        // String env reader with fallback.
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return value;
    }

    private static double readDoubleEnv(String key, double fallback) {
        // Double env reader with safe fallback for invalid values.
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Double.parseDouble(value);
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private static int readIntEnv(String key, int fallback) {
        // Integer env reader with safe fallback for invalid values.
        String value = System.getenv(key);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
