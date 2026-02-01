package com.service.kakfastreams.orders;

import com.service.kakfastreams.orders.utils.OrderTimestampExtractor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.CompressionType;
import org.rocksdb.Options;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;



public class PaymentOrderReport {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String ORDERS_TOPIC = "orders";
    private static final String PAYMENTS_TOPIC = "payments";
    private static final String CUSTOMERS_TOPIC = "customers";
    private static final String PRODUCTS_TOPIC = "products";
    private static final String FINAL_ORDER_PAYMENT_OUTER_REPORT_TOPIC = "payment-order-report";
    private static final Integer WINDOW_SIZE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_SIZE_MINUTE", "1")); // 1 minute window
    private static final Integer WINDOW_GRACE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_GRACE_MINUTE", "1")); // 30 seconds grace period
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    AtomicLong counter = new AtomicLong();

    private static Properties getProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "payment-order-report");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, PaymentOrderReport.JsonSerde.class.getName());
//        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
//        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
//        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 3);
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "/tmp/kafka-streams")); // Unique state directory

        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, OrderTimestampExtractor.class.getName());

        // --- RocksDB Configuration for Storage Cost Reduction ---
        // Configure RocksDB to use CustomRocksDBConfigSetter for compression
        props.put(StreamsConfig.ROCKSDB_CONFIG_SETTER_CLASS_CONFIG, CustomRocksDBConfigSetter.class.getName());

        props.put("max.poll.records", "5000");  // Default is 500; increase/decrease as needed


//        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
//        props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
//        props.put(SaslConfigs.SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
//        props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, "software.amazon.msk.auth.iam.IAMClientCallbackHandler");

        return props;
    }

    public static void main(String[] args) {
        PaymentOrderReport orderReport = new PaymentOrderReport();
        orderReport.buildTopology();
    }

    private void buildTopology() {

        Properties props = getProperties();

        StreamsBuilder builder = new StreamsBuilder();

        final Serde<String> stringSerde = Serdes.String();
        final JsonSerde<JsonNode> jsonNodeSerde = new JsonSerde<>(JsonNode.class);
        final JsonSerde<ObjectNode> objectNodeSerde = new JsonSerde<>(ObjectNode.class);
        final ObjectMapper mapper = new ObjectMapper(); // Re-use ObjectMapper

        // --- Master Data KTables (Customers, Products) ---
        // These tables are materialized views of the master data topics
        KTable<String, JsonNode> customersTable = builder.table(
                CUSTOMERS_TOPIC,
                Consumed.with(stringSerde, jsonNodeSerde),
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as("customer-store")
                        .withKeySerde(stringSerde)
                        .withValueSerde(jsonNodeSerde)
                        .withRetention(Duration.ofDays(365))
        );

        KTable<String, JsonNode> productsTable = builder.table(
                PRODUCTS_TOPIC,
                Consumed.with(stringSerde, jsonNodeSerde),
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as("product-store")
                        .withKeySerde(stringSerde)
                        .withValueSerde(jsonNodeSerde)
                        .withRetention(Duration.ofDays(365))
        );

        // --- 1. enriched-order Ktable: Order KTable joined with customer and product KTable ---
        // Start with orders KStream, enrich with customer, then with product, then materialize to KTable
        KStream<String, ObjectNode> ordersStream = builder.stream(
                        ORDERS_TOPIC,
                        Consumed.with(stringSerde, jsonNodeSerde)
                )
                .mapValues( (readOnlyKey, orderNode) -> (ObjectNode) orderNode); // Cast to ObjectNode

        KStream<String, ObjectNode> ordersWithCustomers = ordersStream.leftJoin(
                customersTable,
                (order, customer) -> {
                    ObjectNode enrichedOrder = mapper.createObjectNode(); // Create a new ObjectNode
                    enrichedOrder.setAll(order); // Copy all fields from the original order

                    if (customer != null) {
                        enrichedOrder.set("customerInfo", customer);
                    } else {
                        enrichedOrder.put("customerInfo", mapper.createObjectNode().put("name", "UNKNOWN_CUSTOMER"));
                    }
                    return enrichedOrder;
                }
        );

        KStream<String, ObjectNode> ordersWithCustomersAndProducts = ordersWithCustomers.leftJoin(
                productsTable,
                (enrichedOrderWithCustomer, product) -> { // 'enrichedOrderWithCustomer' is the result of the previous join
                    ObjectNode finalEnrichedOrder = mapper.createObjectNode(); // Create a new ObjectNode
                    finalEnrichedOrder.setAll(enrichedOrderWithCustomer); // Copy all fields from the previous result

                    if (product != null) {
                        finalEnrichedOrder.set("productInfo", product);
                    } else {
                        finalEnrichedOrder.put("productInfo", mapper.createObjectNode().put("name", "UNKNOWN_PRODUCT"));
                    }
                    ObjectNode orderInfo = mapper.createObjectNode();
                    orderInfo.put("orderId", finalEnrichedOrder.get("orderId").asText());
                    orderInfo.set("orderTimestamp", finalEnrichedOrder.get("orderTimestamp"));
                    orderInfo.set("amount", finalEnrichedOrder.get("amount"));
                    orderInfo.set("currency", finalEnrichedOrder.get("currency"));
                    orderInfo.put("status", finalEnrichedOrder.get("status").asText());
                    // Also add the original order details for clarity in the final report
                    finalEnrichedOrder.set("orderInfo", orderInfo);
                    return finalEnrichedOrder;
                }
        );

        KTable<String, ObjectNode> enrichedOrderKTable = ordersWithCustomersAndProducts.toTable(
                Materialized.<String, ObjectNode, KeyValueStore<Bytes, byte[]>>as("enriched-order-ktable-store")
                        .withKeySerde(stringSerde)
                        .withValueSerde(objectNodeSerde)
                        .withRetention(Duration.ofDays(7)) // Keep enriched orders for 7 days
        );


        // --- 2. payment Ktable: Materialize payments stream into a KTable keyed by orderId ---
        // This KTable will hold the latest payment record for a given orderId. No aggregation.
        KTable<String, ObjectNode> paymentKTable = builder.stream(
                        PAYMENTS_TOPIC,
                        Consumed.with(stringSerde, jsonNodeSerde)
                )
                .selectKey((paymentId, payment) -> payment.get("orderId").asText()) // Re-key by orderId
                .mapValues((readOnlyKey, paymentNode) -> (ObjectNode) paymentNode) // Cast to ObjectNode
                .toTable(
                        Materialized.<String, ObjectNode, KeyValueStore<Bytes, byte[]>>as("latest-payment-ktable-store")
                                .withKeySerde(stringSerde)
                                .withValueSerde(objectNodeSerde)
                                .withRetention(Duration.ofDays(7)) // Retain latest payments for 7 days
                );


        // --- 3. enriched-order-payment Ktable: enriched-order Ktable left joined with payment Ktable ---
        // This KTable represents the combined state. When either KTable updates, the downstream topic gets a new record.
        KTable<String, ObjectNode> finalReportKTable = enrichedOrderKTable
                .outerJoin(
                        paymentKTable,
                        (enrichedOrder, latestPayment) -> {

                            ObjectNode finalReport = mapper.createObjectNode();
                            if(enrichedOrder == null) {
                                enrichedOrder = mapper.createObjectNode();
                            }

                            finalReport.setAll(enrichedOrder); // Copy all enriched order details

                            if (latestPayment != null) {
                                finalReport.set("latestPaymentInfo", latestPayment); // Embed the entire latest payment object
                                finalReport.put("hasPayment", true);
                                finalReport.put("currentOrderPaymentStatus", "ORDER_WITH_LATEST_PAYMENT");
                            } else {
                                finalReport.put("hasPayment", false);
                                finalReport.putNull("latestPaymentInfo");
                                finalReport.put("currentOrderPaymentStatus", "ORDER_NO_PAYMENT");
                            }
                            finalReport.put("lastReportUpdateTimestamp", System.currentTimeMillis());
                            return finalReport;
                        },
                        Materialized.<String, ObjectNode, KeyValueStore<Bytes, byte[]>>as("final-order-payment-report-store")
                                .withKeySerde(stringSerde)
                                .withValueSerde(objectNodeSerde)
                                .withRetention(Duration.ofDays(7)) // Retain final reports for 7 days
                );

        // --- Whenever either order or payment event received, finalReportKTable will produce the result and push it to downstream final report topic ---
        finalReportKTable
                .toStream() // Convert the KTable to a KStream to push updates downstream
                .peek((orderId, finalReport) -> {
                    String currentStatus = finalReport.has("currentOrderPaymentStatus") ? finalReport.get("currentOrderPaymentStatus").asText() : "N/A";
                    boolean hasPayment = finalReport.has("hasPayment") && finalReport.get("hasPayment").asBoolean();
                    String orderTimestampStr = "N/A";
                    if (finalReport.has("orderInfo") && finalReport.get("orderInfo").isObject() && finalReport.get("orderInfo").has("orderTimestamp")) {
                        orderTimestampStr = Instant.ofEpochMilli(finalReport.get("orderInfo").get("orderTimestamp").asLong()).toString();
                    }
                    String latestPaymentId = "N/A";
                    double latestPaymentAmount = 0.0;
                    if (hasPayment && finalReport.has("latestPaymentInfo") && finalReport.get("latestPaymentInfo").isObject()) {
                        latestPaymentId = finalReport.get("latestPaymentInfo").has("paymentId") ? finalReport.get("latestPaymentInfo").get("paymentId").asText() : "N/A";
                        latestPaymentAmount = finalReport.get("latestPaymentInfo").has("amount") ? finalReport.get("latestPaymentInfo").get("amount").asDouble() : 0.0;
                    }
                    long current = counter.incrementAndGet();
                    if (current % 1000 == 0) { // every 1000 records
                        System.out.println("Processed at: " + LocalDateTime.now().format(formatter));
                        System.out.println("Processed " + current + " records so far.");
                    }

//                    System.out.println("FINAL REPORT EMITTED for Order ID: " + orderId +
//                            ", Order TS: " + orderTimestampStr +
//                            ", Current Status: " + currentStatus +
//                            ", Has Payment: " + hasPayment +
//                            ", Latest Payment ID: " + latestPaymentId +
//                            ", Latest Payment Amount: " + String.format("%.2f", latestPaymentAmount) +
//                            ", Last Report Update TS: " + Instant.ofEpochMilli(finalReport.get("lastReportUpdateTimestamp").asLong()));
                })
                .to(FINAL_ORDER_PAYMENT_OUTER_REPORT_TOPIC, Produced.<String, ObjectNode>with(stringSerde, objectNodeSerde));


        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // streams.cleanUp(); // Uncomment this line if you want to clear state stores on every run (useful for testing)
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }



    public static class CustomRocksDBConfigSetter implements RocksDBConfigSetter {

        @Override
        public void setConfig(String storeName, Options options, Map<String, Object> configs) {
            options.setCompressionType(
                    CompressionType.ZSTD_COMPRESSION
            );
            System.out.println("Setting RocksDB compression for store: " + storeName + " to ZSTD_COMPRESSION");
        }

        @Override
        public void close(String storeName, Options options) {
            // No specific cleanup needed for this simple compression setting
            System.out.println("Closing RocksDB options for store: " + storeName);
        }
    }

    public static class JsonSerde<T extends JsonNode> implements Serde<T> {
        private final ObjectMapper objectMapper = new ObjectMapper();
        private final Class<T> type; // Store the specific type for deserialization

        public JsonSerde() {
            this.type = (Class<T>) JsonNode.class; // Default
        }

        public JsonSerde(Class<T> type) {
            this.type = type;
        }

        @Override
        public org.apache.kafka.common.serialization.Serializer<T> serializer() {
            return (topic, data) -> {
                try {
                    return objectMapper.writeValueAsBytes(data);
                } catch (Exception e) {
                    throw new RuntimeException("Error serializing " + type.getSimpleName() + ": " + e.getMessage(), e);
                }
            };
        }

        @Override
        public org.apache.kafka.common.serialization.Deserializer<T> deserializer() {
            return (topic, data) -> {
                try {
                    if (data == null || data.length == 0) {
                        return null;
                    }
                    JsonNode jsonNode = objectMapper.readTree(data);
                    // FIX 3: Safely cast using type.cast() for deserialization
                    if (type.isInstance(jsonNode)) {
                        return type.cast(jsonNode);
                    } else {
                        // This might happen if, for example, you try to deserialize an array into an ObjectNode
                        System.err.println("Warning: Deserialized JSON is not an instance of " + type.getSimpleName() + ". Found: " + jsonNode.getNodeType());
                        return null;
                    }
                } catch (Exception e) {
                    System.err.println("Error deserializing " + type.getSimpleName() + ": " + e.getMessage());
                    return null;
                }
            };
        }
    }
}