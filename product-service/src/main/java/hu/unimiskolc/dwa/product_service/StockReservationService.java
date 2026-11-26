package hu.unimiskolc.dwa.product_service;

import lombok.RequiredArgsConstructor;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;

@Service
@RequiredArgsConstructor
public class StockReservationService {

    public enum Result { RESERVED, REJECTED, DUPLICATE }

    private final ProductRepository productRepository;
    private final ProcessedOrderRepository processedOrderRepository;

    @CacheEvict(value = "products", allEntries = true)
    @Transactional
    public Result reserve(Long orderId, List<OrderEvent.Line> lines) {
        if (processedOrderRepository.existsById(orderId)) {
            return Result.DUPLICATE;
        }
        List<Product> changed = new ArrayList<>();
        for (OrderEvent.Line line : lines) {
            Product product = productRepository.findById(line.getProductId()).orElse(null);
            if (product == null || product.getStock() < line.getQuantity()) {
                return Result.REJECTED;
            }
            product.setStock(product.getStock() - line.getQuantity());
            changed.add(product);
        }
        productRepository.saveAll(changed);
        ProcessedOrder done = new ProcessedOrder();
        done.setOrderId(orderId);
        processedOrderRepository.save(done);
        return Result.RESERVED;
    }
}
