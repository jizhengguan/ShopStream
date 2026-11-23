package hu.unimiskolc.dwa.notification_service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class NotificationListener {

    private static final String ORDER_EVENTS = "order-events";
    private static final String INVENTORY_EVENTS = "inventory-events";

    private final Set<Long> notified = ConcurrentHashMap.newKeySet();

    @KafkaListener(topics = ORDER_EVENTS, groupId = "notification-service")
    public void onOrderEvent(NotificationMessage message) {
        String type = message.getType();
        if (type == null) {
            return;
        }
        if ("OrderPlaced".equals(type)) {
            System.out.println("[order-events] Order " + message.getOrderId() + " placed, waiting for stock decision");
        } else if ("OrderConfirmed".equals(type)) {
            sendEmail(message.getOrderId(), "CONFIRMED");
        } else if ("OrderRejected".equals(type)) {
            sendEmail(message.getOrderId(), "REJECTED");
        }
    }

    @KafkaListener(topics = INVENTORY_EVENTS, groupId = "notification-service")
    public void onInventoryEvent(NotificationMessage message) {
        String type = message.getType();
        if ("StockReserved".equals(type)) {
            sendEmail(message.getOrderId(), "CONFIRMED");
        } else if ("StockRejected".equals(type)) {
            sendEmail(message.getOrderId(), "REJECTED");
        }
    }

    private void sendEmail(Long orderId, String status) {
        if (notified.add(orderId)) {
            System.out.println("EMAIL sent for order " + orderId + ": " + status);
        }
    }
}