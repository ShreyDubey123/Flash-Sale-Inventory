package com.flashsale.chaos;

import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.common.model.OrderStatus;
import com.flashsale.worker.payment.PaymentStateMachine;
import com.flashsale.worker.payment.PaymentStateMachine.CallbackOutcome;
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

class DuplicatePaymentCallbackTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private PaymentStateMachine paymentStateMachine;

    @Test
    void fiveDuplicateCallbacksProduceExactlyOneTransitionAndOneOutboxEvent() throws Exception {
        CreateSaleResult sale = saleAdminService.createSale("Dup-Callback-Sale", 10, 300);
        UUID orderId = reservationService.reserve(sale.saleId(), 5001L).body().orderId();
        String providerEventId = "prov-evt-" + orderId;

        List<CallbackOutcome> outcomes = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(5)) {
            List<Callable<CallbackOutcome>> calls = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                calls.add(() -> paymentStateMachine.handleCallback(providerEventId, orderId, PaymentResult.SUCCESS));
            }
            for (Future<CallbackOutcome> f : pool.invokeAll(calls)) {
                outcomes.add(f.get());
            }
        }

        long nonDuplicates = outcomes.stream().filter(o -> !o.duplicate()).count();
        long duplicates = outcomes.stream().filter(CallbackOutcome::duplicate).count();
        assertThat(nonDuplicates).isEqualTo(1);
        assertThat(duplicates).isEqualTo(4);

        String status = jdbc.queryForObject(
                "SELECT status FROM orders WHERE id = :id",
                Map.of("id", orderId),
                String.class);
        assertThat(status).isEqualTo(OrderStatus.PAID.name());

        Long paidOutboxCount = jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox WHERE aggregate_id = :id AND event_type = 'OrderPaid'",
                Map.of("id", orderId),
                Long.class);
        assertThat(paidOutboxCount).isEqualTo(1);

        Long paymentEventRows = jdbc.queryForObject(
                "SELECT COUNT(*) FROM payment_events WHERE provider_event_id = :eid",
                Map.of("eid", providerEventId),
                Long.class);
        assertThat(paymentEventRows).isEqualTo(1);
    }
}
