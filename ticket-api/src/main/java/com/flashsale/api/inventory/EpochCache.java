package com.flashsale.api.inventory;

import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import com.flashsale.api.persistence.SaleRepository;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Caches sales.epoch from PostgreSQL per pod for up to 1 second.
 * Postgres is the source of truth; epoch is never read from Redis.
 */
@Component
public class EpochCache {

    private final SaleRepository saleRepository;
    private final Cache<Long, Integer> cache;

    public EpochCache(
            SaleRepository saleRepository,
            @Value("${flashsale.epoch-cache-ttl-ms:1000}") long ttlMs) {
        this.saleRepository = saleRepository;
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(Duration.ofMillis(ttlMs))
                .maximumSize(10_000)
                .build();
    }

    public int getEpoch(long saleId) {
        Integer cached = cache.getIfPresent(saleId);
        if (cached != null) {
            return cached;
        }
        return refresh(saleId);
    }

    public int refresh(long saleId) {
        int epoch = saleRepository.findById(saleId)
                .orElseThrow(() -> new NotFoundException("Sale not found: " + saleId))
                .epoch();
        cache.put(saleId, epoch);
        return epoch;
    }

    public void invalidate(long saleId) {
        cache.invalidate(saleId);
    }
}
