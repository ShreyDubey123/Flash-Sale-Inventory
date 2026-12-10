package com.flashsale.api.inventory;

import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OrderRepository.OrderRecord;
import com.flashsale.api.persistence.SaleRepository;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Detects Redis restarts/failovers via Lettuce connection events and run_id changes,
 * plus handles immediate reconciliation triggers after phantom-ticket abandon.
 */
@Component
public class RedisFailoverDetector {

    private static final Logger log = LoggerFactory.getLogger(RedisFailoverDetector.class);

    private final StringRedisTemplate redisTemplate;
    private final SaleRepository saleRepository;
    private final OrderRepository orderRepository;
    private final RedisInventory redisInventory;
    private final InventoryRebuilder inventoryRebuilder;
    private final EpochCache epochCache;

    private final AtomicReference<String> lastRunId = new AtomicReference<>();
    private final AtomicBoolean disconnected = new AtomicBoolean(false);
    private final AtomicBoolean rebuilding = new AtomicBoolean(false);

    public RedisFailoverDetector(
            StringRedisTemplate redisTemplate,
            SaleRepository saleRepository,
            OrderRepository orderRepository,
            RedisInventory redisInventory,
            InventoryRebuilder inventoryRebuilder,
            EpochCache epochCache) {
        this.redisTemplate = redisTemplate;
        this.saleRepository = saleRepository;
        this.orderRepository = orderRepository;
        this.redisInventory = redisInventory;
        this.inventoryRebuilder = inventoryRebuilder;
        this.epochCache = epochCache;
    }

    @PostConstruct
    public void initRunId() {
        try {
            String runId = fetchRunId();
            if (runId != null) {
                lastRunId.set(runId);
                log.info("Connected to Redis run_id={}", runId);
            }
        } catch (Exception e) {
            log.warn("Could not read initial Redis run_id: {}", e.getMessage());
        }
    }

    public void onDisconnected() {
        disconnected.set(true);
        log.warn("Redis connection lost");
    }

    public void onReconnected() {
        if (disconnected.compareAndSet(true, false)) {
            log.warn("Redis connection re-established; verifying run_id and epoch state");
            Thread.startVirtualThread(this::checkForFailoverAndRebuild);
        }
    }

    @Scheduled(fixedDelay = 2000)
    public void scheduledFailoverCheck() {
        checkForFailoverAndRebuild();
    }

    public void checkForFailoverAndRebuild() {
        if (!rebuilding.compareAndSet(false, true)) {
            return;
        }
        try {
            String currentRunId = fetchRunId();
            if (currentRunId == null) {
                return;
            }
            String previousRunId = lastRunId.get();
            boolean runIdChanged = previousRunId != null && !previousRunId.equals(currentRunId);

            List<Long> openSales = saleRepository.findAllOpenSaleIds();
            boolean rebuiltAny = false;
            for (long saleId : openSales) {
                if (runIdChanged || !redisInventory.hasEpochKey(saleId)) {
                    log.warn("Redis failover/state-loss detected for saleId={} (runIdChanged={}, old={}, new={}); rebuilding",
                            saleId, runIdChanged, previousRunId, currentRunId);
                    inventoryRebuilder.rebuild(saleId);
                    rebuiltAny = true;
                }
            }
            if (runIdChanged || previousRunId == null) {
                lastRunId.set(currentRunId);
                if (rebuiltAny) {
                    log.info("Completed failover rebuild for open sales under new run_id={}", currentRunId);
                }
            }
        } catch (Exception e) {
            log.debug("Failover check deferred (Redis unavailable): {}", e.getMessage());
        } finally {
            rebuilding.set(false);
        }
    }

    public void triggerImmediateReconciliation(long saleId) {
        Thread.startVirtualThread(() -> {
            try {
                int epoch = epochCache.refresh(saleId);
                long totalTickets = saleRepository.countTickets(saleId);
                InvariantCounts counts = redisInventory.invariantCheck(saleId, epoch);
                boolean inv1Ok = counts.overlapCount() == 0
                        && (counts.availableCount() + counts.holdsCount() == totalTickets);

                boolean inv2Ok = true;
                if (inv1Ok) {
                    Map<Object, Object> holds = redisInventory.getHoldsEntries(saleId, epoch);
                    List<OrderRecord> active = orderRepository.findActiveBySale(saleId);
                    for (OrderRecord order : active) {
                        Object heldOrderId = holds.get(order.ticketId());
                        if (!order.id().toString().equals(heldOrderId)) {
                            inv2Ok = false;
                            break;
                        }
                    }
                }

                if (!inv1Ok || !inv2Ok) {
                    log.warn("Immediate reconciliation detected drift for saleId={} (inv1Ok={}, inv2Ok={}); rebuilding",
                            saleId, inv1Ok, inv2Ok);
                    inventoryRebuilder.rebuild(saleId);
                }
            } catch (Exception e) {
                log.warn("Immediate reconciliation failed for saleId={}: {}", saleId, e.getMessage());
            }
        });
    }

    private String fetchRunId() {
        Properties info = redisTemplate.execute((RedisCallback<Properties>) conn ->
                conn.serverCommands().info("server"));
        return info == null ? null : info.getProperty("run_id");
    }
}
