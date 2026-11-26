package hu.unimiskolc.dwa.cart_service;

public record CheckoutResult(Long orderId, String status, boolean cartCleared) {
}
