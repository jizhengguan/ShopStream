package hu.unimiskolc.dwa.cart_service;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.util.Map;

/**
 * Service name only: Eureka and Spring Cloud LoadBalancer find order-service.
 */
@FeignClient(name = "order-service")
public interface OrderFeignClient {

    @PostMapping("/orders")
    OrderDto createOrder(@RequestBody Map<String, Object> order);

    @GetMapping("/orders/{id}")
    OrderDto getOrder(@PathVariable("id") Long id);
}
