package hu.unimiskolc.dwa.order_service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class StockEventConsumer {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<Long, OrderEvent> kafkaTemplate;

    @Value("${shopstream.topics.order-events:order-events}")
    private String orderEventsTopic;

    @KafkaListener(topics = "${shopstream.topics.inventory-events:inventory-events}", groupId = "order-service")
    public void onStockEvent(StockEvent event) {
        boolean reserved = StockEvent.STOCK_RESERVED.equals(event.getType());
        String newStatus = reserved ? "CONFIRMED" : "REJECTED";

        orderRepository.findById(event.getOrderId()).ifPresent(order -> {
            order.setStatus(newStatus);
            orderRepository.save(order);
            System.out.println("Order " + order.getId() + " -> " + newStatus);

            String eventType = reserved ? OrderEvent.ORDER_CONFIRMED : OrderEvent.ORDER_REJECTED;
            kafkaTemplate.send(orderEventsTopic, order.getId(),
                    new OrderEvent(order.getId(), eventType, null));
        });
    }
}
