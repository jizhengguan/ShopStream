package hu.unimiskolc.dwa.product_service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class ProductKafkaConsumer {
    private final ProductRepository productRepository;
    private final ProcessedOrderRepository processedOrderRepository;

    @KafkaListener(topics = "order-events", groupId = "product-service")
    @Transactional
    public void consumeOrderPlaced(OrderEvent event) {
        if (processedOrderRepository.existsById(event.getOrderId())) {
            System.out.println("Order " + event.getOrderId() + " already processed, skipping.");
            return;
        }
        Product product = productRepository.findById(1L).orElse(null);
        if (product != null && product.getStock() >= 1) {
            product.setStock(product.getStock() - 1);
            productRepository.save(product);
            System.out.println("Stock reserved for order: " + event.getOrderId());
        } else {
            System.out.println("Stock rejected for order: " + event.getOrderId());
        }
        ProcessedOrder processedOrder = new ProcessedOrder();
        processedOrder.setOrderId(event.getOrderId());
        processedOrderRepository.save(processedOrder);
    }
}