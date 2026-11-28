package hu.unimiskolc.dwa.search_service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class ProductEventConsumer {

    private final ProductSearchRepository repository;

    @KafkaListener(topics = "${shopstream.topics.product-events:product-events}", groupId = "search-service")
    public void onProductEvent(ProductEvent event) {
        String type = event.getType();
        if (type == null) {
            return;
        }
        if (ProductEvent.PRODUCT_DELETED.equals(type)) {
            repository.deleteById(event.getProductId());
        } else {
            repository.save(toDocument(event));
        }
        System.out.println("Indexed " + type + " for product: " + event.getProductId());
    }

    private ProductDocument toDocument(ProductEvent event) {
        ProductDocument document = new ProductDocument();
        document.setId(event.getProductId());
        document.setName(event.getName());
        document.setDescription(event.getDescription());
        document.setCategory(event.getCategory());
        document.setPrice(event.getPrice() == null ? null : event.getPrice().doubleValue());
        document.setStock(event.getStock());
        return document;
    }
}
