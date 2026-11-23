package hu.unimiskolc.dwa.order_service;

import lombok.Data;

import java.math.BigDecimal;

@Data
public class ProductPrice {
    private Long id;
    private BigDecimal price;
}