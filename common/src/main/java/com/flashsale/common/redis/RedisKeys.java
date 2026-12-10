package com.flashsale.common.redis;

/**
 * Epoch-aware Redis key builder using {sale:id} hash tags so all keys for a sale
 * map to the same Redis Cluster hash slot.
 */
public final class RedisKeys {

    private RedisKeys() {
    }

    public static String saleTag(long saleId) {
        return "{sale:" + saleId + "}";
    }

    public static String epochKey(long saleId) {
        return "sale:" + saleTag(saleId) + ":epoch";
    }

    public static String availableKey(long saleId, int epoch) {
        return "sale:" + saleTag(saleId) + ":e" + epoch + ":available";
    }

    public static String holdsKey(long saleId, int epoch) {
        return "sale:" + saleTag(saleId) + ":e" + epoch + ":holds";
    }

    public static String buyersKey(long saleId, int epoch) {
        return "sale:" + saleTag(saleId) + ":e" + epoch + ":buyers";
    }

    public static String rateLimitKey(long userId) {
        return "rl:{" + userId + "}";
    }
}
