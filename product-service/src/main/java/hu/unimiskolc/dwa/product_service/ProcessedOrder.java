package hu.unimiskolc.dwa.product_service;

import jakarta.persistence.*;
import lombok.Data;

@Entity
@Table(name = "processed_orders")
@Data
public class ProcessedOrder {
    @Id
    private Long orderId;
}