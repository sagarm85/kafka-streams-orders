package com.service.kakfastreams.orders.model;
import lombok.Data;

@Data // from Lombok
public class Order {
    private String orderId;
    private String productId;
    private String customerId; // This will be the key for joining
    private long quantity;
}
