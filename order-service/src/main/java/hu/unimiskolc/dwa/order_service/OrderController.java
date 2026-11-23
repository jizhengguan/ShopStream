package hu.unimiskolc.dwa.order_service;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderController {
    private final OrderRepository orderRepository;
    private final KafkaTemplate<Long, OrderEvent> kafkaTemplate;
    
    @Value("${product.service.url}")
    private String productServiceUrl;

    @GetMapping("/{id}")
    public Order getOrder(@PathVariable Long id) {
        return orderRepository.findById(id).orElseThrow();
    }

    @PostMapping
    public Order createOrder(@RequestBody Order order) {
        order.setStatus("PENDING");
        Order savedOrder = orderRepository.save(order);
        OrderEvent event = new OrderEvent(savedOrder.getId(), savedOrder.getStatus());
        kafkaTemplate.send("order-events", savedOrder.getId(), event);
        System.out.println("Sent OrderPlaced event for order: " + savedOrder.getId());
        return savedOrder;
    }
}