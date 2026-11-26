package hu.unimiskolc.dwa.cart_service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.Map;

@Component
public class OrderClient {

    private final RestClient restClient = RestClient.create();
    private final String orderServiceUrl;

    public OrderClient(@Value("${order.service.url}") String orderServiceUrl) {
        this.orderServiceUrl = orderServiceUrl;
    }

    public Long createOrder(Cart cart) {
        List<Map<String, Object>> items = cart.getItems().entrySet().stream()
                .map(entry -> Map.<String, Object>of(
                        "productId", entry.getKey(),
                        "quantity", entry.getValue()))
                .toList();

        OrderDto order = restClient.post()
                .uri(orderServiceUrl + "/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("items", items))
                .retrieve()
                .body(OrderDto.class);

        return order == null ? null : order.getId();
    }

    /**
     * The order becomes CONFIRMED or REJECTED asynchronously (Kafka), so poll for the
     * final status for a limited time instead of assuming the HTTP call decides it.
     */
    public String waitForFinalStatus(Long orderId, int attempts, long sleepMillis) {
        String status = "PENDING";
        for (int i = 0; i < attempts; i++) {
            OrderDto order = restClient.get()
                    .uri(orderServiceUrl + "/orders/{id}", orderId)
                    .retrieve()
                    .body(OrderDto.class);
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
