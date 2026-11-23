package hu.unimiskolc.dwa.order_service;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<Long, OrderEvent> kafkaTemplate;

    @GetMapping("/{id}")
    public ResponseEntity<Order> getOrder(@PathVariable Long id) {
        return orderRepository.findById(id).map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }

    @PostMapping
    public Order createOrder(@RequestBody Order order) {
        order.setStatus("PENDING");
        Order saved = orderRepository.save(order);

        List<OrderEvent.Line> lines = saved.getItems().stream()
                .map(i -> new OrderEvent.Line(i.getProductId(), i.getQuantity()))
                .toList();

        kafkaTemplate.send(KafkaTopicConfig.ORDER_EVENTS, saved.getId(),
                new OrderEvent(saved.getId(), OrderEvent.ORDER_PLACED, lines));

        System.out.println("Published OrderPlaced for order: " + saved.getId());
        return saved;
    }
}