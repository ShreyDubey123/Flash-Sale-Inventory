package com.flashsale.chaos;

import com.flashsale.api.inventory.RedisInventory;
import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ReservationConcurrencyTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private RedisInventory redisInventory;

    @Test
    void tenThousandTicketsFiftyThousandConcurrentUsersZeroOversell() throws Exception {
        int totalTickets = 10_000;
        int totalUsers = 50_000;

        CreateSaleResult sale = saleAdminService.createSale("Concert-10k", totalTickets, 300);
        long saleId = sale.saleId();

        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger soldOutOrRejected = new AtomicInteger();

        try (ExecutorService pool = Executors.newFixedThreadPool(64)) {
            List<Callable<Void>> tasks = new ArrayList<>(totalUsers);
            for (int u = 1; u <= totalUsers; u++) {
                final long userId = u;
                tasks.add(() -> {
                    try {
                        var outcome = reservationService.reserve(saleId, userId);
                        if (!outcome.confirming()) {
                            successCount.incrementAndGet();
                        }
                    } catch (Exception e) {
                        soldOutOrRejected.incrementAndGet();
                    }
                    return null;
                });
            }
            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) {
                f.get();
            }
        }

        assertThat(successCount.get()).isEqualTo(totalTickets);
        assertThat(soldOutOrRejected.get()).isEqualTo(totalUsers - totalTickets);

        Long activeOrders = jdbc.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')",
                Map.of("saleId", saleId),
                Long.class);
        Long distinctTickets = jdbc.queryForObject(
                "SELECT COUNT(DISTINCT ticket_id) FROM orders WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')",
                Map.of("saleId", saleId),
                Long.class);
        Long distinctUsers = jdbc.queryForObject(
                "SELECT COUNT(DISTINCT user_id) FROM orders WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')",
                Map.of("saleId", saleId),
                Long.class);

        assertThat(activeOrders).isEqualTo(totalTickets);
        assertThat(distinctTickets).isEqualTo(totalTickets);
        assertThat(distinctUsers).isEqualTo(totalTickets);

        InvariantCounts counts = redisInventory.invariantCheck(saleId, sale.epoch());
        assertThat(counts.overlapCount()).isZero();
        assertThat(counts.availableCount()).isZero();
        assertThat(counts.holdsCount()).isEqualTo(totalTickets);
    }
}
