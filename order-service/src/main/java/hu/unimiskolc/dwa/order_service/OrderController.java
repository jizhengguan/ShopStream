package hu.unimiskolc.dwa.order_service;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<Long, OrderEvent> kafkaTemplate;

    @Value("${product.service.url}")
    private String productServiceUrl;

    private final RestClient restClient = RestClient.create();

    @GetMapping("/{id}")
    public ResponseEntity<Order> getOrder(@PathVariable Long id) {
        return orderRepository.findById(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }

    @PostMapping
    public Order createOrder(@RequestBody Order order) {
        order.setStatus("PENDING");
        order.setTotalPrice(calculateTotal(order.getItems()));
        Order saved = orderRepository.save(order);

        List<OrderEvent.Line> lines = saved.getItems().stream()
                .map(i -> new OrderEvent.Line(i.getProductId(), i.getQuantity()))
                .toList();
        kafkaTemplate.send(KafkaTopicConfig.ORDER_EVENTS, saved.getId(),
                new OrderEvent(saved.getId(), OrderEvent.ORDER_PLACED, lines));

        System.out.println("Published OrderPlaced for order: " + saved.getId());
        return saved;
    }

    private BigDecimal calculateTotal(List<OrderItem> items) {
        BigDecimal total = BigDecimal.ZERO;
        if (items == null) {
            return total;
        }
        for (OrderItem item : items) {
            ProductPrice product = restClient.get()
                    .uri(productServiceUrl + "/products/{id}", item.getProductId())
                    .retrieve()
                    .body(ProductPrice.class);
            if (product != null && product.getPrice() != null) {
                total = total.add(product.getPrice().multiply(BigDecimal.valueOf(item.getQuantity())));
            }
        }
        return total;
    }
}