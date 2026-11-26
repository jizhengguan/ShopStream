package hu.unimiskolc.dwa.cart_service;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class CartItemRequest {
    private Long productId;
    private Integer quantity;
}
