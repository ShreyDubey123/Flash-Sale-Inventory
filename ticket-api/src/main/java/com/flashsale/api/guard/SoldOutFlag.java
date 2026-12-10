package com.flashsale.api.guard;

import com.flashsale.api.inventory.RedisInventory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-pod optimization flag with a 500 ms TTL.
 * Set only when Redis returns SOLD_OUT; re-validated via SCARD available after expiry.
 * Correctness never depends on this flag.
 */
@Component
public class SoldOutFlag {

    private final RedisInventory redisInventory;
    private final long ttlNanos;
    private final ConcurrentHashMap<Long, Long> soldOutSinceNanos = new ConcurrentHashMap<>();

    public SoldOutFlag(
            RedisInventory redisInventory,
            @Value("${flashsale.sold-out-ttl-ms:500}") long ttlMs) {
        this.redisInventory = redisInventory;
        this.ttlNanos = ttlMs * 1_000_000L;
    }

    public boolean isSoldOut(long saleId, int epoch) {
        Long markedAt = soldOutSinceNanos.get(saleId);
        if (markedAt == null) {
            return false;
        }
        long now = System.nanoTime();
        if (now - markedAt < ttlNanos) {
            return true;
        }
        try {
            long available = redisInventory.availableCount(saleId, epoch);
            if (available > 0) {
                soldOutSinceNanos.remove(saleId, markedAt);
                return false;
            }
            soldOutSinceNanos.put(saleId, now);
            return true;
        } catch (Exception e) {
            soldOutSinceNanos.remove(saleId, markedAt);
            return false;
        }
    }

    public void markSoldOut(long saleId) {
        soldOutSinceNanos.put(saleId, System.nanoTime());
    }

    public void clear(long saleId) {
        soldOutSinceNanos.remove(saleId);
    }
}
