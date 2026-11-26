package hu.unimiskolc.dwa.cart_service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class CheckoutService {

    private static final int POLL_ATTEMPTS = 20;
    private static final long POLL_INTERVAL_MILLIS = 500L;

    private final CartService cartService;
    private final CartRepository cartRepository;
    private final OrderClient orderClient;

    public CheckoutResult checkout(Long userId) {
        Cart cart = cartService.get(userId);
        if (cart.getItems().isEmpty()) {
            throw new IllegalStateException("Cart is empty");
        }

        Long orderId = orderClient.createOrder(cart);
        String status = orderClient.waitForFinalStatus(orderId, POLL_ATTEMPTS, POLL_INTERVAL_MILLIS);

        boolean cleared = "CONFIRMED".equals(status);
        if (cleared) {
            cartRepository.deleteById(userId);
        }

        System.out.println("Checkout for user " + userId + ": order " + orderId + " is " + status
                + (cleared ? ", cart cleared" : ", cart kept"));
        return new CheckoutResult(orderId, status, cleared);
    }
}
