package com.flashsale.worker.reconcile;

import com.flashsale.common.id.Ids;
import com.flashsale.common.redis.LuaScripts;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import com.flashsale.common.redis.RedisKeys;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class ReconciliationJob {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationJob.class);
    private static final int REDIS_BATCH_SIZE = 1000;

    private record OpenSale(long id, int epoch) {
    }

    private record ActiveOrder(UUID id, String ticketId, long userId) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate transactionTemplate;
    private final StringRedisTemplate redisTemplate;
    private final LuaScripts luaScripts;
    private final MeterRegistry meterRegistry;
    private final Duration graceWindow;

    private final ConcurrentHashMap<Long, SaleMetrics> saleMetrics = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, InvariantReport> latestReports = new ConcurrentHashMap<>();

    public ReconciliationJob(
            NamedParameterJdbcTemplate jdbc,
            TransactionTemplate transactionTemplate,
            StringRedisTemplate redisTemplate,
            LuaScripts luaScripts,
            MeterRegistry meterRegistry,
            @Value("${flashsale.grace-window-seconds:10}") long graceWindowSeconds) {
        this.jdbc = jdbc;
        this.transactionTemplate = transactionTemplate;
        this.redisTemplate = redisTemplate;
        this.luaScripts = luaScripts;
        this.meterRegistry = meterRegistry;
        this.graceWindow = Duration.ofSeconds(graceWindowSeconds);
    }

    @Scheduled(fixedDelay = 5000)
    public void reconcileAll() {
        List<OpenSale> openSales = jdbc.query(
                "SELECT id, epoch FROM sales WHERE status = 'OPEN' ORDER BY id",
                Map.of(),
                (rs, rowNum) -> new OpenSale(rs.getLong("id"), rs.getInt("epoch"))
        );
        for (OpenSale sale : openSales) {
            try {
                reconcileSale(sale.id());
            } catch (Exception e) {
                log.warn("Reconciliation failed for saleId={}: {}", sale.id(), e.getMessage());
            }
        }
    }

    public InvariantReport reconcileSale(long saleId) {
        // Re-check status; skip while PAUSED or non-OPEN
        List<OpenSale> current = jdbc.query(
                "SELECT id, epoch FROM sales WHERE id = :saleId AND status = 'OPEN'",
                Map.of("saleId", saleId),
                (rs, rowNum) -> new OpenSale(rs.getLong("id"), rs.getInt("epoch"))
        );
        if (current.isEmpty()) {
            return null;
        }
        int epoch = current.get(0).epoch();

        Long totalTicketsObj = jdbc.queryForObject(
                "SELECT COUNT(*) FROM tickets WHERE sale_id = :saleId",
                Map.of("saleId", saleId),
                Long.class);
        long totalTickets = totalTicketsObj == null ? 0L : totalTicketsObj;

        InvariantCounts counts = luaScripts.evalshaInvariant(saleId, epoch);
        boolean inv1Ok = counts.overlapCount() == 0
                && (counts.availableCount() + counts.holdsCount() == totalTickets);

        List<ActiveOrder> activeOrders = jdbc.query(
                """
                SELECT id, ticket_id, user_id
                FROM orders
                WHERE sale_id = :saleId
                  AND status IN ('RESERVED', 'PAYMENT_PENDING', 'PAID')
                """,
                Map.of("saleId", saleId),
                (rs, rowNum) -> new ActiveOrder(
                        rs.getObject("id", UUID.class),
                        rs.getString("ticket_id"),
                        rs.getLong("user_id")
                )
        );

        Map<Object, Object> holds = redisTemplate.opsForHash().entries(RedisKeys.holdsKey(saleId, epoch));
        Map<Object, Object> buyers = redisTemplate.opsForHash().entries(RedisKeys.buyersKey(saleId, epoch));

        long missingInRedis = 0;
        for (ActiveOrder order : activeOrders) {
            Object heldOrderId = holds.get(order.ticketId());
            if (!order.id().toString().equals(heldOrderId)) {
                missingInRedis++;
            }
        }

        // Build reverse map orderId -> userId from Redis buyers so leaked holds also clear buyers
        Map<String, Long> orderIdToUserId = new HashMap<>(buyers.size() * 2);
        for (var entry : buyers.entrySet()) {
            try {
                orderIdToUserId.put(String.valueOf(entry.getValue()), Long.parseLong(String.valueOf(entry.getKey())));
            } catch (NumberFormatException ignored) {
            }
        }

        long leaksReleased = 0;
        Instant now = Instant.now();
        for (var entry : holds.entrySet()) {
            String ticketId = String.valueOf(entry.getKey());
            String orderIdStr = String.valueOf(entry.getValue());
            UUID orderId;
            try {
                orderId = UUID.fromString(orderIdStr);
            } catch (IllegalArgumentException e) {
                continue;
            }

            List<Integer> exists = jdbc.queryForList(
                    "SELECT 1 FROM orders WHERE id = :id",
                    Map.of("id", orderId),
                    Integer.class);

            if (exists.isEmpty() && orderId.version() == 7 && Ids.isOlderThan(orderId, graceWindow, now)) {
                long userId = orderIdToUserId.getOrDefault(orderIdStr, 0L);
                luaScripts.evalshaRelease(saleId, epoch, ticketId, userId, orderId);
                leaksReleased++;
                log.info("Released leaked Redis hold after grace window: saleId={} epoch={} ticketId={} orderId={}",
                        saleId, epoch, ticketId, orderId);
            }
        }

        boolean inv2Ok = (missingInRedis == 0);
        boolean rebuildTriggered = false;
        if (!inv1Ok || !inv2Ok) {
            log.error("Invariant violation for saleId={} epoch={}: inv1Ok={} (avail={}, holds={}, overlap={}, total={}), missingInRedis={}; triggering rebuild",
                    saleId, epoch, inv1Ok, counts.availableCount(), counts.holdsCount(), counts.overlapCount(), totalTickets, missingInRedis);
            rebuildSale(saleId);
            rebuildTriggered = true;
        }

        InvariantReport report = new InvariantReport(
                saleId,
                epoch,
                totalTickets,
                counts.availableCount(),
                counts.holdsCount(),
                counts.overlapCount(),
                activeOrders.size(),
                missingInRedis,
                leaksReleased,
                inv1Ok,
                inv2Ok,
                rebuildTriggered,
                now
        );
        latestReports.put(saleId, report);
        recordMetrics(report);
        return report;
    }

    public InvariantReport getLatestReport(long saleId) {
        return latestReports.get(saleId);
    }

    private void rebuildSale(long saleId) {
        Integer newEpoch = transactionTemplate.execute(status -> {
            jdbc.queryForObject("SELECT pg_advisory_xact_lock(:saleId)", Map.of("saleId", saleId), Object.class);
            Integer epoch = jdbc.queryForObject(
                    "UPDATE sales SET status = 'PAUSED', epoch = epoch + 1 WHERE id = :saleId RETURNING epoch",
                    Map.of("saleId", saleId),
                    Integer.class
            );
            if (epoch == null) {
                throw new IllegalStateException("Sale not found during rebuild: " + saleId);
            }

            List<String> allTickets = jdbc.queryForList(
                    "SELECT ticket_id FROM tickets WHERE sale_id = :saleId ORDER BY ticket_id",
                    Map.of("saleId", saleId),
                    String.class
            );
            List<ActiveOrder> activeOrders = jdbc.query(
                    """
                    SELECT id, ticket_id, user_id
                    FROM orders
                    WHERE sale_id = :saleId
                      AND status IN ('RESERVED', 'PAYMENT_PENDING', 'PAID')
                    """,
                    Map.of("saleId", saleId),
                    (rs, rowNum) -> new ActiveOrder(
                            rs.getObject("id", UUID.class),
                            rs.getString("ticket_id"),
                            rs.getLong("user_id")
                    )
            );

            Set<String> activeTicketIds = new HashSet<>(activeOrders.size() * 2);
            Map<String, String> holds = new HashMap<>(activeOrders.size() * 2);
            Map<String, String> buyers = new HashMap<>(activeOrders.size() * 2);
            for (ActiveOrder order : activeOrders) {
                activeTicketIds.add(order.ticketId());
                holds.put(order.ticketId(), order.id().toString());
                buyers.put(String.valueOf(order.userId()), order.id().toString());
            }

            List<String> available = new ArrayList<>();
            for (String t : allTickets) {
                if (!activeTicketIds.contains(t)) {
                    available.add(t);
                }
            }

            String availableKey = RedisKeys.availableKey(saleId, epoch);
            String holdsKey = RedisKeys.holdsKey(saleId, epoch);
            String buyersKey = RedisKeys.buyersKey(saleId, epoch);
            redisTemplate.delete(List.of(availableKey, holdsKey, buyersKey));

            if (!available.isEmpty()) {
                byte[] availBytes = availableKey.getBytes(StandardCharsets.UTF_8);
                for (int i = 0; i < available.size(); i += REDIS_BATCH_SIZE) {
                    List<String> chunk = available.subList(i, Math.min(i + REDIS_BATCH_SIZE, available.size()));
                    byte[][] members = chunk.stream().map(s -> s.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
                    redisTemplate.executePipelined((RedisCallback<Object>) conn -> {
                        conn.setCommands().sAdd(availBytes, members);
                        return null;
                    });
                }
            }
            if (!holds.isEmpty()) {
                redisTemplate.opsForHash().putAll(holdsKey, holds);
            }
            if (!buyers.isEmpty()) {
                redisTemplate.opsForHash().putAll(buyersKey, buyers);
            }
            redisTemplate.opsForValue().set(RedisKeys.epochKey(saleId), String.valueOf(epoch));
            jdbc.update("UPDATE sales SET status = 'OPEN' WHERE id = :saleId", Map.of("saleId", saleId));
            return epoch;
        });
        log.info("Reconciliation rebuild complete for saleId={} newEpoch={}", saleId, newEpoch);
    }

    private void recordMetrics(InvariantReport report) {
        SaleMetrics metrics = saleMetrics.computeIfAbsent(report.saleId(), id -> new SaleMetrics(id, meterRegistry));
        metrics.invariant1Ok.set(report.invariant1Ok() ? 1 : 0);
        metrics.invariant2Ok.set(report.invariant2Ok() ? 1 : 0);
        metrics.available.set(report.redisAvailable());
        metrics.holds.set(report.redisHolds());
        metrics.overlap.set(report.redisOverlap());
        metrics.leaksReleased.addAndGet(report.leakedHoldsReleased());
    }

    private static final class SaleMetrics {
        final AtomicInteger invariant1Ok = new AtomicInteger(1);
        final AtomicInteger invariant2Ok = new AtomicInteger(1);
        final AtomicLong available = new AtomicLong(0);
        final AtomicLong holds = new AtomicLong(0);
        final AtomicLong overlap = new AtomicLong(0);
        final AtomicLong leaksReleased = new AtomicLong(0);

        SaleMetrics(long saleId, MeterRegistry registry) {
            String tag = String.valueOf(saleId);
            Gauge.builder("flashsale.reconcile.invariant1.ok", invariant1Ok, AtomicInteger::get)
                    .tag("saleId", tag).register(registry);
            Gauge.builder("flashsale.reconcile.invariant2.ok", invariant2Ok, AtomicInteger::get)
                    .tag("saleId", tag).register(registry);
            Gauge.builder("flashsale.reconcile.available", available, AtomicLong::get)
                    .tag("saleId", tag).register(registry);
            Gauge.builder("flashsale.reconcile.holds", holds, AtomicLong::get)
                    .tag("saleId", tag).register(registry);
            Gauge.builder("flashsale.reconcile.overlap", overlap, AtomicLong::get)
                    .tag("saleId", tag).register(registry);
            Gauge.builder("flashsale.reconcile.leaks.released", leaksReleased, AtomicLong::get)
                    .tag("saleId", tag).register(registry);
        }
    }
}
