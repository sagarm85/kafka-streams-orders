package com.service.kakfastreams.orders.streams;

import com.service.kakfastreams.orders.model.Order;
import org.apache.kafka.streams.kstream.KeyValueMapper;

// Implements KeyValueMapper for KStream.join(GlobalKTable) or KStream.selectKey
public class OrderToCustomerKeyExtractor implements KeyValueMapper<String, Order, String> {
    @Override
    public String apply(String key, Order order) {
        return order != null ? order.getCustomerId() : null;
    }
}