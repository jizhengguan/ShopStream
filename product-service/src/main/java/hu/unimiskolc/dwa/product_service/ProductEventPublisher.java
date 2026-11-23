package hu.unimiskolc.dwa.product_service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ProductEventPublisher {

    private final KafkaTemplate<Long, ProductEvent> kafkaTemplate;

    public void created(Product product) {
        publish(ProductEvent.PRODUCT_CREATED, product);
    }

    public void updated(Product product) {
        publish(ProductEvent.PRODUCT_UPDATED, product);
    }

    public void deleted(Product product) {
        publish(ProductEvent.PRODUCT_DELETED, product);
    }

    private void publish(String type, Product product) {
        ProductEvent event = new ProductEvent(type, product.getId(), product.getName(),
                product.getDescription(), product.getCategory(), product.getPrice(), product.getStock());
        kafkaTemplate.send(KafkaTopicConfig.PRODUCT_EVENTS, product.getId(), event);
        System.out.println("Published " + type + " for product: " + product.getId());
    }
}
