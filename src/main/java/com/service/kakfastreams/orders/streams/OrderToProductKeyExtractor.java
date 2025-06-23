package com.service.kakfastreams.orders.streams;

import com.service.kakfastreams.orders.model.Order;
import org.apache.kafka.streams.kstream.KeyValueMapper;

// For grouping orders by product ID
public class OrderToProductKeyExtractor implements KeyValueMapper<String, Order, String> {
    @Override
    public String apply(String key, Order order) {
        return order != null ? order.getProductId() : null;
    }
}