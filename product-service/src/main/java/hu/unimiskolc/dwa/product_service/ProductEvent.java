package hu.unimiskolc.dwa.product_service;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ProductEvent {

    public static final String PRODUCT_CREATED = "ProductCreated";
    public static final String PRODUCT_UPDATED = "ProductUpdated";
    public static final String PRODUCT_DELETED = "ProductDeleted";

    private String type;
    private Long productId;
    private String name;
    private String description;
    private String category;
    private BigDecimal price;
    private Integer stock;
}
