package com.service.kakfastreams.orders.model;

import lombok.Data;

@Data
public class EnrichedOrder {
    private String orderId;
    private String productId;
    private long quantity;
    private String customerId;
    private String customerName;
    private String customerRegion;
}