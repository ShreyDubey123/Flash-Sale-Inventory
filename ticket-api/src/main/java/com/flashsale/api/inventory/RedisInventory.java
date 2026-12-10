package com.flashsale.api.inventory;

import com.flashsale.common.redis.LuaScripts;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import com.flashsale.common.redis.RedisKeys;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Component
public class RedisInventory {

    private static final int BATCH_SIZE = 1000;

    private final StringRedisTemplate redisTemplate;
    private final LuaScripts luaScripts;

    public RedisInventory(StringRedisTemplate redisTemplate, LuaScripts luaScripts) {
        this.redisTemplate = redisTemplate;
        this.luaScripts = luaScripts;
    }

    public String reserve(long saleId, int epoch, long userId, UUID orderId) {
        return luaScripts.evalshaReserve(saleId, epoch, userId, orderId);
    }

    public void release(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        luaScripts.evalshaRelease(saleId, epoch, ticketId, userId, orderId);
    }

    public void abandon(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        luaScripts.evalshaAbandon(saleId, epoch, ticketId, userId, orderId);
    }

    public InvariantCounts invariantCheck(long saleId, int epoch) {
        return luaScripts.evalshaInvariant(saleId, epoch);
    }

    public long availableCount(long saleId, int epoch) {
        Long size = redisTemplate.opsForSet().size(RedisKeys.availableKey(saleId, epoch));
        return size == null ? 0L : size;
    }

    public long holdsCount(long saleId, int epoch) {
        Long size = redisTemplate.opsForHash().size(RedisKeys.holdsKey(saleId, epoch));
        return size == null ? 0L : size;
    }

    public Map<Object, Object> getHoldsEntries(long saleId, int epoch) {
        return redisTemplate.opsForHash().entries(RedisKeys.holdsKey(saleId, epoch));
    }

    public boolean hasEpochKey(long saleId) {
        Boolean exists = redisTemplate.hasKey(RedisKeys.epochKey(saleId));
        return Boolean.TRUE.equals(exists);
    }

    public void populateEpoch(
            long saleId,
            int newEpoch,
            List<String> availableTickets,
            Map<String, String> holds,
            Map<String, String> buyers) {

        String availableKey = RedisKeys.availableKey(saleId, newEpoch);
        String holdsKey = RedisKeys.holdsKey(saleId, newEpoch);
        String buyersKey = RedisKeys.buyersKey(saleId, newEpoch);
        String epochKey = RedisKeys.epochKey(saleId);

        redisTemplate.delete(List.of(availableKey, holdsKey, buyersKey));

        if (!availableTickets.isEmpty()) {
            byte[] availableKeyBytes = availableKey.getBytes(StandardCharsets.UTF_8);
            for (int i = 0; i < availableTickets.size(); i += BATCH_SIZE) {
                List<String> chunk = availableTickets.subList(i, Math.min(i + BATCH_SIZE, availableTickets.size()));
                byte[][] members = chunk.stream()
                        .map(s -> s.getBytes(StandardCharsets.UTF_8))
                        .toArray(byte[][]::new);
                redisTemplate.executePipelined((RedisCallback<Object>) conn -> {
                    conn.setCommands().sAdd(availableKeyBytes, members);
                    return null;
                });
            }
        }

        if (!holds.isEmpty()) {
            putAllChunked(holdsKey, holds);
        }
        if (!buyers.isEmpty()) {
            putAllChunked(buyersKey, buyers);
        }

        redisTemplate.opsForValue().set(epochKey, String.valueOf(newEpoch));
    }

    public void deleteEpochKeys(long saleId, int epoch) {
        if (epoch <= 0) {
            return;
        }
        redisTemplate.delete(List.of(
                RedisKeys.availableKey(saleId, epoch),
                RedisKeys.holdsKey(saleId, epoch),
                RedisKeys.buyersKey(saleId, epoch)
        ));
    }

    private void putAllChunked(String key, Map<String, String> map) {
        List<Map.Entry<String, String>> entries = new ArrayList<>(map.entrySet());
        for (int i = 0; i < entries.size(); i += BATCH_SIZE) {
            List<Map.Entry<String, String>> slice = entries.subList(i, Math.min(i + BATCH_SIZE, entries.size()));
            Map<String, String> chunk = new java.util.HashMap<>(slice.size());
            for (var e : slice) {
                chunk.put(e.getKey(), e.getValue());
            }
            redisTemplate.opsForHash().putAll(key, chunk);
        }
    }
}
