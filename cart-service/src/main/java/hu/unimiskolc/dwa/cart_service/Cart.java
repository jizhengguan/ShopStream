package hu.unimiskolc.dwa.cart_service;

import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.redis.core.RedisHash;
import org.springframework.data.redis.core.TimeToLive;

import java.util.LinkedHashMap;
import java.util.Map;

@Data
@NoArgsConstructor
@RedisHash("carts")
public class Cart {

    @Id
    private Long userId;

    private Map<Long, Integer> items = new LinkedHashMap<>();

    @TimeToLive
    private Long ttl;
}
