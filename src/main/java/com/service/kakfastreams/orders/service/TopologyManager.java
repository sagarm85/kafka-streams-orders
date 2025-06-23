package com.service.kakfastreams.orders.service;

import com.common.kafkastreams.service.DynamicTopologyBuilder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.common.kafkastreams.config.AggregationDefinition;
import com.common.kafkastreams.service.TopicProvisioner;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
public class TopologyManager {

    @Autowired
    private DynamicTopologyBuilder dynamicTopologyBuilder;
    @Autowired
    private TopicProvisioner topicProvisioner;
    @Autowired
    private ObjectMapper objectMapper; // Spring Boot provides this automatically
    @Autowired
    private StreamsBuilder streamsBuilder; // The single StreamsBuilder instance provided by Spring Kafka in this application

    // In a real application, you might load from a DB, Kafka topic, or Spring Cloud Config.
    // For this example, we'll load from resources/config/
    private static final String AGGREGATION_CONFIG_LOCATION = "classpath:config/aggregation-customer-orders-enrichment.json";

    @PostConstruct
    public void buildAllTopologies() {
        log.info("Loading aggregation definitions...");
        List<AggregationDefinition> definitions = loadAggregationDefinitions();

        for (AggregationDefinition def : definitions) {
            log.info("Applying aggregation definition: {}", def.getId());
            try {
                // Provision output topic if enabled
                if (def.getOutputTopic().isEnabled()) {
                    topicProvisioner.provisionTopic(def.getOutputTopic());
                }
                dynamicTopologyBuilder.buildAggregationTopology(streamsBuilder, def);
            } catch (Exception e) {
                log.error("Failed to build topology for aggregation ID: {}", def.getId(), e);
                // Depending on criticality, you might want to stop the application or isolate the failure
            }
        }
        log.info("All configured aggregation topologies built.");
    }

    private List<AggregationDefinition> loadAggregationDefinitions() {
        List<AggregationDefinition> definitions = new ArrayList<>();
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        try {
            Resource[] resources = resolver.getResources(AGGREGATION_CONFIG_LOCATION);
            for (Resource resource : resources) {
                try {
                    AggregationDefinition def = objectMapper.readValue(resource.getInputStream(), AggregationDefinition.class);
                    definitions.add(def);
                } catch (IOException e) {
                    log.error("Failed to read aggregation definition from {}: {}", resource.getFilename(), e.getMessage());
                }
            }
        } catch (IOException e) {
            log.error("Failed to find aggregation configuration resources.", e);
        }
        return definitions;
    }
}
