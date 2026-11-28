package hu.unimiskolc.dwa.cart_service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
@RequiredArgsConstructor
public class OrderClient {

    private final OrderFeignClient orderFeignClient;

    public Long createOrder(Cart cart) {
        List<Map<String, Object>> items = cart.getItems().entrySet().stream()
                .map(entry -> Map.<String, Object>of(
                        "productId", entry.getKey(),
                        "quantity", entry.getValue()))
                .toList();

        OrderDto order = orderFeignClient.createOrder(Map.of("items", items));
        return order == null ? null : order.getId();
    }

    /**
     * The order becomes CONFIRMED or REJECTED asynchronously (Kafka), so poll for the
     * final status for a limited time instead of assuming the HTTP call decides it.
     */
    public String waitForFinalStatus(Long orderId, int attempts, long sleepMillis) {
        String status = "PENDING";
        for (int i = 0; i < attempts; i++) {
            OrderDto order = orderFeignClient.getOrder(orderId);
            status = order == null ? "PENDING" : order.getStatus();
            if ("CONFIRMED".equals(status) || "REJECTED".equals(status)) {
                return status;
            }
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return status;
            }
        }
        return status;
    }
}
