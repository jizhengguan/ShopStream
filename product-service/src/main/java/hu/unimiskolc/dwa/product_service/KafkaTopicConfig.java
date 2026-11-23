package hu.unimiskolc.dwa.product_service;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    public static final String ORDER_EVENTS = "order-events";
    public static final String INVENTORY_EVENTS = "inventory-events";
    public static final String PRODUCT_EVENTS = "product-events";

    @Bean
    public NewTopic orderEvents() {
        return TopicBuilder.name(ORDER_EVENTS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryEvents() {
        return TopicBuilder.name(INVENTORY_EVENTS).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic productEvents() {
        return TopicBuilder.name(PRODUCT_EVENTS).partitions(3).replicas(1).build();
    }
}