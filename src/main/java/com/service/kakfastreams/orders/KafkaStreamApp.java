package com.service.kakfastreams.orders;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;

@SpringBootApplication
// Important: Scan both your application's packages and the common library's packages
//@ComponentScan(basePackages = {"com.service.kakfastreams.orders", "com.common.kafkastreams"})
@ComponentScan(basePackages = {"com.service.kakfastreams.orders"})
public class KafkaStreamApp {
    public static void main(String[] args) {
        SpringApplication.run(KafkaStreamApp.class, args);
    }
}
