package com.service.kakfastreams.orders;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.service.kakfastreams.orders.utils.OrderTimestampExtractor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.KeyValueStore;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;


public class PaymentOrderKStreamReport {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String ORDERS_TOPIC = "orders";
    private static final String PAYMENTS_TOPIC = "payments";
    private static final String CUSTOMERS_TOPIC = "customers";
    private static final String PRODUCTS_TOPIC = "products";
    private static final String FINAL_ORDER_PAYMENT_REPORT_TOPIC = "final-order-payment-report";
    private static final Integer WINDOW_SIZE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_SIZE_MINUTE", "1")); // 1 minute window
    private static final Integer WINDOW_GRACE_MINUTES = Integer.parseInt(System.getenv().getOrDefault("WINDOW_GRACE_MINUTE", "1")); // 30 seconds grace period


    private static Properties getProperties() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "full-payment-order-report");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, PaymentOrderKStreamReport.JsonSerde.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
//        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100);
//        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 3);
        props.put(StreamsConfig.STATE_DIR_CONFIG,
                System.getenv().getOrDefault("KAFKA_STREAMS_STATE_DIR", "/tmp/kafka-streams")); // Unique state directory

        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, OrderTimestampExtractor.class.getName());


//        props.put(StreamsConfig.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
//        props.put(SaslConfigs.SASL_MECHANISM, "AWS_MSK_IAM");
//        props.put(SaslConfigs.SASL_JAAS_CONFIG, "software.amazon.msk.auth.iam.IAMLoginModule required;");
//        props.put(SaslConfigs.SASL_CLIENT_CALLBACK_HANDLER_CLASS, "software.amazon.msk.auth.iam.IAMClientCallbackHandler");

        return props;
    }

    public static void main(String[] args) {
        PaymentOrderKStreamReport orderReport = new PaymentOrderKStreamReport();
        orderReport.buildTopology();
    }

    private void buildTopology() {

        Properties props = getProperties();

        StreamsBuilder builder = new StreamsBuilder();
        final Serde<String> stringSerde = Serdes.String();
        // Use JsonSerde<JsonNode> for master data if they might not be strictly objects
        final JsonSerde<JsonNode> jsonNodeSerde = new JsonSerde<>(JsonNode.class);
        // Use JsonSerde<ObjectNode> for streams where we expect and operate on JSON objects
        final JsonSerde<ObjectNode> objectNodeSerde = new JsonSerde<>(ObjectNode.class);
        final ObjectMapper mapper = new ObjectMapper(); // Re-use ObjectMapper

        // --- Master Data KTables (Customers, Products) ---
        // These tables are materialized views of the master data topics
        KTable<String, JsonNode> customersTable = builder.table(
                CUSTOMERS_TOPIC,
                Consumed.with(stringSerde, jsonNodeSerde), // Keep jsonNodeSerde here, as customer/product data might be arbitrary JSON
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as("customer-store")
                        .withKeySerde(stringSerde)
                        .withValueSerde(jsonNodeSerde)
                        .withRetention(Duration.ofDays(365))
        );

        KTable<String, JsonNode> productsTable = builder.table(
                PRODUCTS_TOPIC,
                Consumed.with(stringSerde, jsonNodeSerde), // Keep jsonNodeSerde here
                Materialized.<String, JsonNode, KeyValueStore<Bytes, byte[]>>as("product-store")
                        .withKeySerde(stringSerde)
                        .withValueSerde(jsonNodeSerde)
                        .withRetention(Duration.ofDays(365))
        );

        // --- 1. Enriched Order KStream: Order KStream joined with customer and product KTable ---
        KStream<String, ObjectNode> ordersStream = builder.stream(
                ORDERS_TOPIC,
                Consumed.with(stringSerde, objectNodeSerde) // Changed to objectNodeSerde
        );
        // No need for .mapValues((readOnlyKey, orderNode) -> (ObjectNode) orderNode) here
        // as Consumed.with(..., objectNodeSerde) already ensures the type.

        // Join with customersTable
        KStream<String, ObjectNode> ordersWithCustomers = ordersStream.leftJoin(
                customersTable,
                (order, customer) -> {
                    ObjectNode enriched = mapper.createObjectNode();
                    enriched.setAll(order); // Copy original order fields
                    if (customer != null) {
                        enriched.set("customerInfo", customer);
                    } else {
                        enriched.put("customerInfo", mapper.createObjectNode().put("name", "UNKNOWN_CUSTOMER"));
                    }
                    return enriched;
                }
        );

        // Join with productsTable
        KStream<String, ObjectNode> enrichedOrderKStream = ordersWithCustomers.leftJoin(
                productsTable,
                (orderWithCustomer, product) -> {
                    ObjectNode enriched = mapper.createObjectNode();
                    enriched.setAll(orderWithCustomer); // Copy all from previous join (order fields, customerInfo)
                    if (product != null) {
                        enriched.set("productInfo", product);
                    } else {
                        enriched.put("productInfo", mapper.createObjectNode().put("name", "UNKNOWN_PRODUCT"));
                    }
                    return enriched;
                }
        );


        // --- 2. Payment KStream ---
        // Prepare the payment KStream for joining, ensuring it's keyed by orderId
        KStream<String, ObjectNode> paymentsStream = builder.stream(
                        PAYMENTS_TOPIC,
                        Consumed.with(stringSerde, objectNodeSerde) // Changed to objectNodeSerde
                )
                .selectKey((paymentId, payment) -> payment.get("orderId").asText());
        // No need for .mapValues((readOnlyKey, paymentNode) -> (ObjectNode) paymentNode) here
        // as Consumed.with(..., objectNodeSerde) already ensures the type.


        // --- 3. KStream-KStream Left Join: Enriched Order KStream left joined with Payment KStream ---
        // This will produce records when an enriched order event is processed,
        // and will include any matching payment event within the defined time window.
        KStream<String, ObjectNode> finalReportStream = enrichedOrderKStream.leftJoin(
                paymentsStream,
                (enrichedOrder, payment) -> {
                    ObjectNode finalReport = mapper.createObjectNode();
                    // No need for explicit cast anymore, as enrichedOrder is now guaranteed to be ObjectNode
                    if(enrichedOrder == null) {
                        enrichedOrder = mapper.createObjectNode(); // Create an empty ObjectNode if null
                    }
                    enrichedOrder.fields().forEachRemaining(entry -> finalReport.set(entry.getKey(), entry.getValue()));

                    if (payment != null) {
                        finalReport.set("latestPaymentInfo", payment); // Embed the entire payment object
                        finalReport.put("hasPayment", true);
                        finalReport.put("currentOrderPaymentStatus", "ORDER_WITH_PAYMENT");
                    } else {
                        finalReport.put("hasPayment", false);
                        finalReport.putNull("latestPaymentInfo");
                        finalReport.put("currentOrderPaymentStatus", "ORDER_NO_PAYMENT");
                    }
                    finalReport.put("lastReportUpdateTimestamp", System.currentTimeMillis());
                    return finalReport;
                },
                // Define the join window. Events must fall within this window to be joined.
                // Using a 5-minute window with a 1-minute grace period for potential out-of-orderness.
                JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), Duration.ofMinutes(WINDOW_GRACE_MINUTES)),
                // Explicitly define serdes for the Joined object (optional but good practice)
                StreamJoined.with(stringSerde, objectNodeSerde, objectNodeSerde)
        );

        // --- Push to downstream final report topic ---
        finalReportStream
                .peek((orderId, finalReport) -> {
                    String currentStatus = finalReport.has("currentOrderPaymentStatus") ? finalReport.get("currentOrderPaymentStatus").asText() : "N/A";
                    boolean hasPayment = finalReport.has("hasPayment") && finalReport.get("hasPayment").asBoolean();
                    String orderTimestampStr = "N/A";
                    if (finalReport.has("orderTimestamp")) { // orderTimestamp is now top-level
                        orderTimestampStr = Instant.ofEpochMilli(finalReport.get("orderTimestamp").asLong()).toString();
                    }
                    String latestPaymentId = "N/A";
                    double latestPaymentAmount = 0.0;
                    if (hasPayment && finalReport.has("latestPaymentInfo") && finalReport.get("latestPaymentInfo").isObject()) {
                        latestPaymentId = finalReport.get("latestPaymentInfo").has("paymentId") ? finalReport.get("latestPaymentInfo").get("paymentId").asText() : "N/A";
                        latestPaymentAmount = finalReport.get("latestPaymentInfo").has("amount") ? finalReport.get("latestPaymentInfo").get("amount").asDouble() : 0.0;
                    }

                    System.out.println("FINAL REPORT EVENT EMITTED for Order ID: " + orderId +
                            ", Order TS: " + orderTimestampStr +
                            ", Current Status: " + currentStatus +
                            ", Has Payment: " + hasPayment +
                            ", Latest Payment ID: " + latestPaymentId +
                            ", Latest Payment Amount: " + String.format("%.2f", latestPaymentAmount) +
                            ", Last Report Update TS: " + Instant.ofEpochMilli(finalReport.get("lastReportUpdateTimestamp").asLong()));
                })
                .to(FINAL_ORDER_PAYMENT_REPORT_TOPIC, Produced.<String, ObjectNode>with(stringSerde, objectNodeSerde));


        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // streams.cleanUp(); // Uncomment this line if you want to clear state stores on every run (useful for testing)
        streams.start();

        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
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