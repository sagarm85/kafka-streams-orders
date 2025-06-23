package com.service.kakfastreams.orders.streams;

import com.service.kakfastreams.orders.model.Customer;
import com.service.kakfastreams.orders.model.EnrichedOrder;
import com.service.kakfastreams.orders.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.kstream.ValueJoiner;

// Implements ValueJoiner for KStream-KTable joins
@Slf4j
public class OrderCustomerValueJoiner implements ValueJoiner<Order, Customer, EnrichedOrder> {
    @Override
    public EnrichedOrder apply(Order order, Customer customer) {
        log.info("Joining Order: {} with Customer: {}", order, customer);
        EnrichedOrder enriched = new EnrichedOrder();
        if (order != null) {
            enriched.setOrderId(order.getOrderId());
            enriched.setProductId(order.getProductId());
            enriched.setQuantity(order.getQuantity());
            enriched.setCustomerId(order.getCustomerId());
        }
        if (customer != null) {
            enriched.setCustomerName(customer.getDisplayName());
            enriched.setCustomerRegion(customer.getRegion());
        }
        return enriched;
    }
}
