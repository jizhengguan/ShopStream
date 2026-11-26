package hu.unimiskolc.dwa.product_service;

import lombok.RequiredArgsConstructor;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ProductQueryService {

    private final ProductRepository productRepository;

    @Cacheable(value = "products", key = "#id", unless = "#result == null")
    public Product findById(Long id) {
        System.out.println("CACHE MISS for product " + id + ", reading from MySQL");
        return productRepository.findById(id).orElse(null);
    }
}
