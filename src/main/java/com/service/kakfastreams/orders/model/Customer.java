package com.service.kakfastreams.orders.model;

import lombok.Data;

@Data
public class Customer {
    private String customerId;
    private String displayName;
    private String region;
}