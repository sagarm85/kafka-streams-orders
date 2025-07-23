package com.service.kakfastreams.orders.utils;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.streams.processor.TimestampExtractor;

public class OrderTimestampExtractor implements TimestampExtractor {
    @Override
    public long extract(org.apache.kafka.clients.consumer.ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof JsonNode) {
            JsonNode jsonNode = (JsonNode) record.value();
            if (jsonNode.has("timestamp")) {
                return jsonNode.get("timestamp").asLong();
            } else if (jsonNode.has("paymentTimestamp")) {
                return jsonNode.get("paymentTimestamp").asLong();
            }
        }
        return record.timestamp();
    }
}