package com.flashsale.api.guard;

import com.flashsale.common.redis.RedisKeys;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
public class RateLimiter {

    private final StringRedisTemplate redisTemplate;
    private final boolean enabled;
    private final Duration window;
    private final long maxRequests;

    public RateLimiter(
            StringRedisTemplate redisTemplate,
            @Value("${flashsale.rate-limit.enabled:true}") boolean enabled,
            @Value("${flashsale.rate-limit.window-seconds:10}") long windowSeconds,
            @Value("${flashsale.rate-limit.max-requests:20}") long maxRequests) {
        this.redisTemplate = redisTemplate;
        this.enabled = enabled;
        this.window = Duration.ofSeconds(windowSeconds);
        this.maxRequests = maxRequests;
    }

    public boolean allow(long userId) {
        if (!enabled) {
            return true;
        }
        String key = RedisKeys.rateLimitKey(userId);
        Long count = redisTemplate.opsForValue().increment(key);
        if (count == null) {
            return true;
        }
        if (count == 1L) {
            redisTemplate.expire(key, window);
        }
        return count <= maxRequests;
    }
}
