package hu.unimiskolc.dwa.cart_service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class CartService {

    /** Carts expire after 24 hours of inactivity (see @TimeToLive on Cart). */
    private static final long TTL_SECONDS = 24 * 60 * 60L;

    private final CartRepository cartRepository;

    public Cart get(Long userId) {
        return cartRepository.findById(userId).orElseGet(() -> empty(userId));
    }

    public Cart addItem(Long userId, Long productId, int quantity) {
        Cart cart = get(userId);
        cart.getItems().merge(productId, quantity, Integer::sum);
        return save(cart);
    }

    public Cart setQuantity(Long userId, Long productId, int quantity) {
        Cart cart = get(userId);
        if (quantity <= 0) {
            cart.getItems().remove(productId);
        } else {
            cart.getItems().put(productId, quantity);
        }
        return save(cart);
    }

    public Cart removeItem(Long userId, Long productId) {
        Cart cart = get(userId);
        cart.getItems().remove(productId);
        return save(cart);
    }

    public void clear(Long userId) {
        cartRepository.deleteById(userId);
    }

    private Cart save(Cart cart) {
        cart.setTtl(TTL_SECONDS);
        return cartRepository.save(cart);
    }

    private Cart empty(Long userId) {
        Cart cart = new Cart();
        cart.setUserId(userId);
        cart.setTtl(TTL_SECONDS);
        return cart;
    }
}
