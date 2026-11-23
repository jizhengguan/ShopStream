package hu.unimiskolc.dwa.order_service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class StockEventConsumer {

    private final OrderRepository orderRepository;

    @KafkaListener(topics = KafkaTopicConfig.INVENTORY_EVENTS, groupId = "order-service")
    public void onStockEvent(StockEvent event) {
        String newStatus = StockEvent.STOCK_RESERVED.equals(event.getType()) ? "CONFIRMED" : "REJECTED";
        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(newStatus);
            orderRepository.save(order);
            System.out.println("Order " + order.getId() + " -> " + newStatus);
        });
    }
}