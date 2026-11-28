package hu.unimiskolc.dwa.order_service;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * No host and no port: Feign asks Eureka for the instances of "product-service"
 * and Spring Cloud LoadBalancer picks one of them.
 */
@FeignClient(name = "product-service")
public interface ProductClient {

    @GetMapping("/products/{id}")
    ProductPrice findById(@PathVariable("id") Long id);
}
