package com.flashsale.common.redis;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.connection.ReturnType;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads Redis Lua scripts once via SCRIPT LOAD and invokes them via EVALSHA,
 * automatically reloading on NOSCRIPT (e.g. after a Redis restart).
 */
@Component
public class LuaScripts {

    private static final Logger log = LoggerFactory.getLogger(LuaScripts.class);

    public static final String RESERVE = "reserve";
    public static final String RELEASE = "release";
    public static final String ABANDON = "abandon";
    public static final String INVARIANT = "invariant";

    private static final Map<String, String> SCRIPT_PATHS = Map.of(
            RESERVE, "lua/reserve.lua",
            RELEASE, "lua/release.lua",
            ABANDON, "lua/abandon.lua",
            INVARIANT, "lua/invariant.lua"
    );

    private final StringRedisTemplate redisTemplate;
    private final Map<String, String> scriptSources = new ConcurrentHashMap<>();
    private final Map<String, String> scriptShas = new ConcurrentHashMap<>();

    public LuaScripts(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        loadSources();
    }

    private void loadSources() {
        for (var entry : SCRIPT_PATHS.entrySet()) {
            try {
                ClassPathResource resource = new ClassPathResource(entry.getValue());
                String source = resource.getContentAsString(StandardCharsets.UTF_8);
                scriptSources.put(entry.getKey(), source);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to read Lua script: " + entry.getValue(), e);
            }
        }
    }

    @PostConstruct
    public void preloadScripts() {
        try {
            for (String name : SCRIPT_PATHS.keySet()) {
                loadScript(name);
            }
            log.info("Preloaded {} Redis Lua scripts via SCRIPT LOAD", scriptShas.size());
        } catch (Exception e) {
            log.warn("Could not preload Lua scripts at startup (will lazy-load on first call): {}", e.getMessage());
        }
    }

    public String loadScript(String name) {
        String source = scriptSources.get(name);
        if (source == null) {
            throw new IllegalArgumentException("Unknown Lua script: " + name);
        }
        String sha = redisTemplate.execute((RedisCallback<String>) connection ->
                connection.scriptingCommands().scriptLoad(source.getBytes(StandardCharsets.UTF_8)));
        if (sha == null) {
            throw new IllegalStateException("Redis SCRIPT LOAD returned null for " + name);
        }
        scriptShas.put(name, sha);
        return sha;
    }

    public String evalshaReserve(long saleId, int epoch, long userId, UUID orderId) {
        String available = RedisKeys.availableKey(saleId, epoch);
        String buyers = RedisKeys.buyersKey(saleId, epoch);
        String holds = RedisKeys.holdsKey(saleId, epoch);

        byte[] res = evalShaWithReload(
                RESERVE,
                ReturnType.VALUE,
                3,
                available, buyers, holds,
                String.valueOf(userId), orderId.toString()
        );
        return res == null ? null : new String(res, StandardCharsets.UTF_8);
    }

    public void evalshaRelease(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        String available = RedisKeys.availableKey(saleId, epoch);
        String buyers = RedisKeys.buyersKey(saleId, epoch);
        String holds = RedisKeys.holdsKey(saleId, epoch);

        evalShaWithReload(
                RELEASE,
                ReturnType.INTEGER,
                3,
                available, buyers, holds,
                ticketId, String.valueOf(userId), orderId.toString()
        );
    }

    public void evalshaAbandon(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        String available = RedisKeys.availableKey(saleId, epoch);
        String buyers = RedisKeys.buyersKey(saleId, epoch);
        String holds = RedisKeys.holdsKey(saleId, epoch);

        evalShaWithReload(
                ABANDON,
                ReturnType.INTEGER,
                3,
                available, buyers, holds,
                ticketId, String.valueOf(userId), orderId.toString()
        );
    }

    public InvariantCounts evalshaInvariant(long saleId, int epoch) {
        String available = RedisKeys.availableKey(saleId, epoch);
        String holds = RedisKeys.holdsKey(saleId, epoch);

        List<Object> result = evalShaWithReload(
                INVARIANT,
                ReturnType.MULTI,
                2,
                available, holds
        );
        if (result == null || result.size() < 3) {
            throw new IllegalStateException("Unexpected invariant.lua result: " + result);
        }
        long availableCount = ((Number) result.get(0)).longValue();
        long holdsCount = ((Number) result.get(1)).longValue();
        long overlapCount = ((Number) result.get(2)).longValue();
        return new InvariantCounts(availableCount, holdsCount, overlapCount);
    }

    @SuppressWarnings("unchecked")
    private <T> T evalShaWithReload(String name, ReturnType returnType, int numKeys, String... keysAndArgs) {
        String sha = scriptShas.computeIfAbsent(name, this::loadScript);
        byte[][] rawArgs = toUtf8Bytes(keysAndArgs);
        try {
            return (T) redisTemplate.execute((RedisCallback<Object>) connection ->
                    connection.scriptingCommands().evalSha(sha, returnType, numKeys, rawArgs));
        } catch (RuntimeException ex) {
            if (isNoScriptError(ex)) {
                log.info("Redis returned NOSCRIPT for '{}'; reloading via SCRIPT LOAD", name);
                String reloadedSha = loadScript(name);
                return (T) redisTemplate.execute((RedisCallback<Object>) connection ->
                        connection.scriptingCommands().evalSha(reloadedSha, returnType, numKeys, rawArgs));
            }
            throw ex;
        }
    }

    private static byte[][] toUtf8Bytes(String[] values) {
        byte[][] bytes = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = values[i].getBytes(StandardCharsets.UTF_8);
        }
        return bytes;
    }

    private static boolean isNoScriptError(Throwable t) {
        Throwable cur = t;
        while (cur != null) {
            String msg = cur.getMessage();
            if (msg != null && msg.contains("NOSCRIPT")) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
    }

    public record InvariantCounts(long availableCount, long holdsCount, long overlapCount) {
    }
}
