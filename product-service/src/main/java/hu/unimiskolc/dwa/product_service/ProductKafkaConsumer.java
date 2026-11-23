package hu.unimiskolc.dwa.product_service;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ProductKafkaConsumer {

    private final StockReservationService stockReservationService;
    private final KafkaTemplate<Long, StockEvent> kafkaTemplate;

    @KafkaListener(topics = KafkaTopicConfig.ORDER_EVENTS, groupId = "product-service")
    public void onOrderEvent(OrderEvent event) {
        if (!OrderEvent.ORDER_PLACED.equals(event.getType())) {
            return;
        }
        StockReservationService.Result result =
                stockReservationService.reserve(event.getOrderId(), event.getLines());

        if (result == StockReservationService.Result.DUPLICATE) {
            System.out.println("Order " + event.getOrderId() + " already processed, skipping.");
            return;
        }
        String type = result == StockReservationService.Result.RESERVED
                ? StockEvent.STOCK_RESERVED
                : StockEvent.STOCK_REJECTED;
        kafkaTemplate.send(KafkaTopicConfig.INVENTORY_EVENTS, event.getOrderId(),
                new StockEvent(event.getOrderId(), type));
        System.out.println(type + " for order: " + event.getOrderId());
    }
}