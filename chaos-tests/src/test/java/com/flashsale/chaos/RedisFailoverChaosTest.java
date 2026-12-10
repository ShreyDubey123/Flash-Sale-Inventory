package com.flashsale.chaos;

import com.flashsale.api.inventory.InventoryRebuilder;
import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.worker.payment.PaymentStateMachine;
import com.flashsale.worker.payment.PaymentStateMachine.PaymentResult;
import com.flashsale.worker.reconcile.InvariantReport;
import com.flashsale.worker.reconcile.ReconciliationJob;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisCallback;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class RedisFailoverChaosTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private InventoryRebuilder inventoryRebuilder;

    @Autowired
    private PaymentStateMachine paymentStateMachine;

    @Autowired
    private ReconciliationJob reconciliationJob;

    @Test
    void redisCrashAndRebuildMidSaleNeverOversells() throws Exception {
        int totalTickets = 1_000;
        int totalUsers = 5_000;

        CreateSaleResult sale = saleAdminService.createSale("Chaos-Failover-Sale", totalTickets, 300);
        long saleId = sale.saleId();

        AtomicBoolean stopPayments = new AtomicBoolean(false);

        try (ExecutorService pool = Executors.newFixedThreadPool(48)) {
            // Concurrent chaos thread: flush/wipe Redis mid-sale (simulating failover data loss) then rebuild
            Future<?> chaosFuture = pool.submit(() -> {
                Thread.sleep(150);
                // Simulate Redis crash + restart with lost in-memory state
                redisTemplate.execute((RedisCallback<Object>) conn -> {
                    conn.serverCommands().flushAll();
                    return null;
                });
                inventoryRebuilder.rebuild(saleId);
                return null;
            });

            // Concurrent random payment callbacks on existing orders
            Future<?> paymentFuture = pool.submit(() -> {
                while (!stopPayments.get()) {
                    List<UUID> reserved = jdbc.queryForList(
                            "SELECT id FROM orders WHERE sale_id = :saleId AND status = 'RESERVED' LIMIT 50",
                            Map.of("saleId", saleId),
                            UUID.class);
                    for (UUID orderId : reserved) {
                        PaymentResult result = ThreadLocalRandom.current().nextDouble() < 0.85
                                ? PaymentResult.SUCCESS
                                : PaymentResult.FAILURE;
                        paymentStateMachine.handleCallback("chaos-evt-" + orderId, orderId, result);
                    }
                    Thread.sleep(25);
                }
                return null;
            });

            List<Callable<Void>> reserveTasks = new ArrayList<>(totalUsers);
            for (int u = 1; u <= totalUsers; u++) {
                final long userId = u;
                reserveTasks.add(() -> {
                    for (int attempt = 0; attempt < 3; attempt++) {
                        try {
                            reservationService.reserve(saleId, userId);
                            break;
                        } catch (Exception e) {
                            // Expected during PAUSED / SOLD_OUT / DUPLICATE; retry briefly on PAUSED
                            if (e.getMessage() != null && e.getMessage().contains("not open")) {
                                Thread.sleep(20);
                            } else {
                                break;
                            }
                        }
                    }
                    return null;
                });
            }

            List<Future<Void>> futures = pool.invokeAll(reserveTasks);
            for (Future<Void> f : futures) {
                f.get();
            }
            chaosFuture.get();
            stopPayments.set(true);
            paymentFuture.get();
        }

        // Wait past grace window and run reconciliation
        Thread.sleep(5100);
        InvariantReport report = reconciliationJob.reconcileSale(saleId);
        if (report != null && report.rebuildTriggered()) {
            report = reconciliationJob.reconcileSale(saleId);
        }

        Long activeAndPaid = jdbc.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')",
                Map.of("saleId", saleId),
                Long.class);
        Long doubleOwnedTickets = jdbc.queryForObject(
                """
                SELECT COUNT(*) FROM (
                    SELECT ticket_id FROM orders
                    WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')
                    GROUP BY ticket_id HAVING COUNT(*) > 1
                ) t
                """,
                Map.of("saleId", saleId),
                Long.class);
        Long doubleOwnedUsers = jdbc.queryForObject(
                """
                SELECT COUNT(*) FROM (
                    SELECT user_id FROM orders
                    WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')
                    GROUP BY user_id HAVING COUNT(*) > 1
                ) u
                """,
                Map.of("saleId", saleId),
                Long.class);

        assertThat(activeAndPaid).isLessThanOrEqualTo(totalTickets);
        assertThat(doubleOwnedTickets).isZero();
        assertThat(doubleOwnedUsers).isZero();
        assertThat(report).isNotNull();
        assertThat(report.invariant1Ok()).isTrue();
        assertThat(report.invariant2Ok()).isTrue();
    }
}
