package com.flashsale.chaos;

import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.common.model.OrderStatus;
import com.flashsale.worker.expiry.ExpirySweeper;
import com.flashsale.worker.payment.PaymentStateMachine;
import com.flashsale.worker.payment.PaymentStateMachine.PaymentResult;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class ExpiryRaceTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private ExpirySweeper expirySweeper;

    @Autowired
    private PaymentStateMachine paymentStateMachine;

    @Test
    void concurrentExpiryAndPaymentCallbacksProduceSingleDeterministicStatePerOrder() throws Exception {
        int ticketCount = 200;
        CreateSaleResult sale = saleAdminService.createSale("Expiry-Race-Sale", ticketCount, 1);
        long saleId = sale.saleId();

        List<UUID> orderIds = new ArrayList<>(ticketCount);
        for (int u = 1; u <= ticketCount; u++) {
            orderIds.add(reservationService.reserve(saleId, u).body().orderId());
        }

        // Wait until holds are right at expiry boundary
        Thread.sleep(1100);

        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            List<Callable<Void>> tasks = new ArrayList<>();
            tasks.add(() -> {
                expirySweeper.sweepSale(saleId);
                return null;
            });
            for (UUID orderId : orderIds) {
                tasks.add(() -> {
                    paymentStateMachine.handleCallback("race-evt-" + orderId, orderId, PaymentResult.SUCCESS);
                    return null;
                });
            }
            List<Future<Void>> futures = pool.invokeAll(tasks);
            for (Future<Void> f : futures) {
                f.get();
            }
        }

        List<String> statuses = jdbc.queryForList(
                "SELECT status FROM orders WHERE sale_id = :saleId",
                Map.of("saleId", saleId),
                String.class);

        assertThat(statuses).hasSize(ticketCount);
        for (String status : statuses) {
            assertThat(OrderStatus.valueOf(status)).isIn(
                    OrderStatus.PAID,
                    OrderStatus.EXPIRED,
                    OrderStatus.REFUND_PENDING
            );
        }

        Long doubleOwned = jdbc.queryForObject(
                """
                SELECT COUNT(*) FROM (
                    SELECT ticket_id FROM orders
                    WHERE sale_id = :saleId AND status IN ('RESERVED','PAYMENT_PENDING','PAID')
                    GROUP BY ticket_id HAVING COUNT(*) > 1
                ) t
                """,
                Map.of("saleId", saleId),
                Long.class);
        assertThat(doubleOwned).isZero();
    }
}
