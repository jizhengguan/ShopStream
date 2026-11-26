package hu.unimiskolc.dwa.cart_service;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/carts")
@RequiredArgsConstructor
public class CartController {

    private final CartService cartService;
    private final CheckoutService checkoutService;

    @GetMapping("/{userId}")
    public Cart get(@PathVariable Long userId) {
        return cartService.get(userId);
    }

    @PostMapping("/{userId}/items")
    public Cart addItem(@PathVariable Long userId, @RequestBody CartItemRequest request) {
        int quantity = request.getQuantity() == null ? 1 : request.getQuantity();
        return cartService.addItem(userId, request.getProductId(), quantity);
    }

    @PutMapping("/{userId}/items/{productId}")
    public Cart setQuantity(@PathVariable Long userId,
                            @PathVariable Long productId,
                            @RequestBody CartItemRequest request) {
        int quantity = request.getQuantity() == null ? 0 : request.getQuantity();
        return cartService.setQuantity(userId, productId, quantity);
    }

    @DeleteMapping("/{userId}/items/{productId}")
    public Cart removeItem(@PathVariable Long userId, @PathVariable Long productId) {
        return cartService.removeItem(userId, productId);
    }

    @DeleteMapping("/{userId}")
    public ResponseEntity<Void> clear(@PathVariable Long userId) {
        cartService.clear(userId);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{userId}/checkout")
    public ResponseEntity<CheckoutResult> checkout(@PathVariable Long userId) {
        try {
            return ResponseEntity.ok(checkoutService.checkout(userId));
        } catch (IllegalStateException e) {
            return ResponseEntity.badRequest().build();
        }
    }
}
