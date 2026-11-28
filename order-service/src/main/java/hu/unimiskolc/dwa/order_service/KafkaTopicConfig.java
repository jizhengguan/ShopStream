package hu.unimiskolc.dwa.order_service;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * The topic names come from config-server (shopstream.topics.*), so renaming a topic
 * is a configuration change and not a code change.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${shopstream.topics.order-events:order-events}")
    private String orderEvents;

    @Value("${shopstream.topics.inventory-events:inventory-events}")
    private String inventoryEvents;

    @Value("${shopstream.topics.product-events:product-events}")
    private String productEvents;

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(orderEvents).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryEventsTopic() {
        return TopicBuilder.name(inventoryEvents).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic productEventsTopic() {
        return TopicBuilder.name(productEvents).partitions(3).replicas(1).build();
    }
}
