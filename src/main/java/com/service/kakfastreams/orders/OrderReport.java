package com.service.kakfastreams.orders;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.KeyValue; // Added for KeyValue in .map()
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.processor.TimestampExtractor;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

public class OrderReport {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String APPLICATION_ID = "orders-enrichment-service"; // New ID
    private static final String ORDERS_INPUT_TOPIC = "orders";
    private static final String CUSTOMERS_INPUT_TOPIC = "customers";
    private static final String PRODUCTS_INPUT_TOPIC = "products";
    private static final String FINAL_REPORT_OUTPUT_TOPIC = "order-report-final";
    private static final Integer WINDOW_SIZE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_SIZE_MINUTE", "1")); // 1 minute window
    private static final Integer WINDOW_GRACE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_GRACE_MINUTE", "1")); // 30 seconds grace period
    private static final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private static final File f = new File("/app/state");
    public static void main(String[] args) {
        OrderReport orderReport = new OrderReport();
        orderReport.buildTopology();
        orderReport.triggerDiskUsageScheduler();
    }

    private void triggerDiskUsageScheduler() {
        scheduler.schedule(() -> {
            try {
                long free = f.getFreeSpace();
                long total = f.getTotalSpace();
                long used = total - free;

                System.out.printf("DISK_USAGE_MB: %.2f MB, DISK_FREE_MB: %.2f MB%n",
                        used / 1024.0 / 1024, free / 1024.0 / 1024);
            } catch (Exception e) {
                System.err.println("Error checking disk usage: " + e.getMessage());
            }
        }, 2, java.util.concurrent.TimeUnit.MINUTES);
    }

    private void buildTopology() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, APPLICATION_ID);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv("KAFKA_BOOTSTRAP_SERVERS"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        // Default value serde will be our custom JsonNodeSerde
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JsonNodeSerde.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
//        props.put(StreamsConfig.STATE_DIR_CONFIG, "/tmp/kafka-streams-final-app-windowed-spring");
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "/tmp/kafka-streams")); // Unique state directory

//        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
//        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);

        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
        props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
        props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, "software.amazon.msk.auth.iam.IAMClientCallbackHandler");


        // Instantiate our custom JsonNodeSerde
        final Serde<JsonNode> jsonSerde = new JsonNodeSerde();

        StreamsBuilder builder = new StreamsBuilder();

        // 1. KStream for Orders
        KStream<String, JsonNode> ordersStream = builder.stream(
                ORDERS_INPUT_TOPIC,
                Consumed.with(Serdes.String(), jsonSerde)
                        .withTimestampExtractor(new OrderTimestampExtractor())
        );

        // 2. GlobalKTable for Customers
        GlobalKTable<String, JsonNode> customersGlobalKTable = builder.globalTable(
                CUSTOMERS_INPUT_TOPIC,
                Consumed.with(Serdes.String(), jsonSerde)
        );

        // 3. KTable for Products
        KTable<String, JsonNode> productsKTable = builder.table(
                PRODUCTS_INPUT_TOPIC,
                Consumed.with(Serdes.String(), jsonSerde)
        );

        // --- Instantiate our ValueJoiner classes ---
        OrdersCustomerJoiner ordersCustomerJoiner = new OrdersCustomerJoiner();
        OrdersProductsJoiner ordersProductsJoiner = new OrdersProductsJoiner();


        // Step 1: Join Orders (KStream) with Customers (GlobalKTable)
        KStream<String, JsonNode> ordersWithCustomerIdKey = ordersStream.selectKey((orderId, orderValue) -> {
            return orderValue.get("customerId").asText();
        });


        KStream<String, JsonNode> ordersJoinedWithCustomers = ordersWithCustomerIdKey.join(
                customersGlobalKTable,
                (customerId, orderJsonNode) -> {
                    return customerId;
                }, // Key for GlobalKTable lookup
                ordersCustomerJoiner
        );

        // Step 2: Join the result with Products (KStream-KTable join)
        StreamJoined<String, JsonNode, JsonNode> ordersProductsStreamJoined = StreamJoined.with(
                Serdes.String(), // Key serde (KStream's key)
                jsonSerde,       // Left value serde (KStream's value)
                jsonSerde        // Right value serde (KTable's value)
        );

        KStream<String, JsonNode> ordersJoinedWithCustomersAndProducts = ordersJoinedWithCustomers
                .selectKey((customerId, combinedNode) -> combinedNode.get("productId").asText())
                .join(productsKTable, ordersProductsJoiner);

        // Re-key back to original orderId for windowing context and output
        KStream<String, JsonNode> finalReportStream = ordersJoinedWithCustomersAndProducts
                .selectKey((productId, value) -> value.get("orderId").asText());

        // --- Explicit Tumbling Window with Grace Period ---
        TimeWindows tumblingWindow = TimeWindows.ofSizeAndGrace(Duration.ofMinutes(WINDOW_SIZE_MINUTES), Duration.ofSeconds(WINDOW_GRACE_MINUTES));

        KTable<Windowed<String>, JsonNode> windowedOrderReports = finalReportStream
                .groupByKey(Grouped.with(Serdes.String(), jsonSerde)) // Group by orderId
                .windowedBy(tumblingWindow) // Apply the tumbling window
                .reduce(
                        (aggValue, newValue) -> newValue, // Simple reducer: just pass the new value
                        Materialized.<String, JsonNode, WindowStore<Bytes, byte[]>>as("order-report-window-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(jsonSerde) // Use the custom jsonSerde here
                );
//                .suppress(Suppressed.untilTimeLimit(Duration.ofMinutes(WINDOW_SIZE_MINUTES), Suppressed.BufferConfig.unbounded()));

        // Convert the KTable<Windowed<String>, JsonNode> back to KStream<String, JsonNode> for output
        KStream<String, JsonNode> outputStream = windowedOrderReports
                .toStream()
                .map((windowedKey, value) -> new KeyValue<>(windowedKey.key(), value));

        // Send the final joined, enriched, and window-processed orders to the output topic.


        outputStream
                .peek((key, value) -> System.out.println("Joined record emitted: Key=" + key))
                .to(
                FINAL_REPORT_OUTPUT_TOPIC,
                Produced.with(Serdes.String(), jsonSerde) // Use the custom jsonSerde here
        );

        // Build and start the Kafka Streams application
        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        streams.cleanUp(); // Use with caution in production
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    // --- Custom JsonNode Serde ---
    public static class JsonNodeSerde implements Serde<JsonNode> {
        private final ObjectMapper objectMapper = new ObjectMapper();

        @Override
        public Serializer<JsonNode> serializer() {
            return new Serializer<JsonNode>() {
                @Override
                public byte[] serialize(String topic, JsonNode data) {
                    if (data == null) {
                        return null;
                    }
                    try {
                        return objectMapper.writeValueAsBytes(data);
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to serialize JsonNode: " + e.getMessage(), e);
                    }
                }
            };
        }

        @Override
        public Deserializer<JsonNode> deserializer() {
            return new Deserializer<JsonNode>() {
                @Override
                public JsonNode deserialize(String topic, byte[] data) {
                    if (data == null) {
                        return null;
                    }
                    try {
                        return objectMapper.readTree(data);
                    } catch (IOException e) {
                        throw new RuntimeException("Failed to deserialize JsonNode: " + e.getMessage(), e);
                    }
                }
            };
        }

        @Override
        public void configure(Map<String, ?> configs, boolean isKey) {
            // No specific configuration needed for ObjectMapper here, but good to implement
        }

        @Override
        public void close() {
            // No resources to close for ObjectMapper
        }
    }


    // Custom Timestamp Extractor (NOW CORRECTED to expect JsonNode directly)
    private static class OrderTimestampExtractor implements TimestampExtractor {
        // No ObjectMapper needed here anymore as record.value() is already JsonNode
        // private static final ObjectMapper MAPPER = new ObjectMapper(); // REMOVE THIS LINE

        @Override
        public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
            // CRUCIAL CHANGE: Cast to JsonNode directly
            // record.value() is now expected to be JsonNode because of Consumed.with(... jsonSerde)
            JsonNode jsonNode = (JsonNode) record.value();

            if (jsonNode == null) {
                System.err.println("Warning: Record value is null. Using record timestamp.");
                return record.timestamp();
            }

            try {
                if (jsonNode.has("timestamp") && jsonNode.get("timestamp").isIntegralNumber()) {
                    return jsonNode.get("timestamp").asLong();
                } else {
                    System.err.println("Warning: Order record missing or invalid 'timestamp' field. Using record timestamp. Record: " + jsonNode.toString());
                    return record.timestamp();
                }
            } catch (Exception e) { // Catch any potential issues with has/get (though unlikely now)
                System.err.println("Error extracting timestamp from JsonNode: " + jsonNode.toString() + " - " + e.getMessage());
                return record.timestamp();
            }
        }
    }

    // --- Dedicated ValueJoiner Classes ---

    // ValueJoiner for KStream<String, JsonNode> (Order) and GlobalKTable<String, JsonNode> (Customer)
    // LeftValue: Order JsonNode
    // RightValue: Customer JsonNode
    // OutputValue: Combined Order+Customer JsonNode
    private static class OrdersCustomerJoiner implements ValueJoiner<JsonNode, JsonNode, JsonNode> {
        private final ObjectMapper objectMapper = new ObjectMapper();

        @Override
        public JsonNode apply(JsonNode orderJsonNode, JsonNode customerJsonNode) {
            ObjectNode combinedNode = objectMapper.createObjectNode();
            // Add all fields from the order
            combinedNode.setAll((ObjectNode) orderJsonNode);

            // Add customer name if available
            if (customerJsonNode != null && customerJsonNode.has("customerName")) {
                combinedNode.set("customerName", customerJsonNode.get("customerName"));
            } else {
                combinedNode.put("customerName", "UNKNOWN_CUSTOMER");
            }
            return combinedNode;
        }
    }

    // ValueJoiner for KStream<String, JsonNode> (Combined Order+Customer) and KTable<String, JsonNode> (Product)
    // LeftValue: Combined Order+Customer JsonNode
    // RightValue: Product JsonNode
    // OutputValue: Final Combined Order+Customer+Product JsonNode
    private static class OrdersProductsJoiner implements ValueJoiner<JsonNode, JsonNode, JsonNode> {
        private final ObjectMapper objectMapper = new ObjectMapper();

        @Override
        public JsonNode apply(JsonNode combinedOrderCustomerNode, JsonNode productJsonNode) {
            ObjectNode finalNode = objectMapper.createObjectNode();
            // Add all fields from the previous combined node
            finalNode.setAll((ObjectNode) combinedOrderCustomerNode);

            // Add product details if available
            if (productJsonNode != null && productJsonNode.has("productName") && productJsonNode.has("price")) {
                finalNode.set("productName", productJsonNode.get("productName"));
                finalNode.set("price", productJsonNode.get("price"));
            } else {
                finalNode.put("productName", "UNKNOWN_PRODUCT");
                finalNode.put("price", 0.0);
            }
            return finalNode;
        }
    }
}