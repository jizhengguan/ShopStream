package hu.unimiskolc.dwa.notification_service;

import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
public class NotificationMessage {

    private Long orderId;
    private String type;
    private List<Line> lines;

    @Data
    @NoArgsConstructor
    public static class Line {
        private Long productId;
        private Integer quantity;
    }
}