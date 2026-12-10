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

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LatePaymentRefundTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private ExpirySweeper expirySweeper;

    @Autowired
    private PaymentStateMachine paymentStateMachine;

    @Test
    void lateSuccessAfterExpiryTransitionsToRefundPendingWithoutDoubleOwnership() {
        CreateSaleResult sale = saleAdminService.createSale("Late-Payment-Sale", 1, 1);
        long saleId = sale.saleId();

        // User 1 reserves the ticket, then it expires
        var order1 = reservationService.reserve(saleId, 7001L).body();
        UUID orderId1 = order1.orderId();
        String ticketId = order1.ticketId();

        jdbc.update("UPDATE orders SET expires_at = now() - interval '5 seconds' WHERE id = :id",
                Map.of("id", orderId1));
        assertThat(expirySweeper.sweepSale(saleId)).isEqualTo(1);

        // User 2 legitimately reserves and pays for the released ticket
        var order2 = reservationService.reserve(saleId, 7002L).body();
        UUID orderId2 = order2.orderId();
        assertThat(order2.ticketId()).isEqualTo(ticketId);
        paymentStateMachine.handleCallback("evt-user2", orderId2, PaymentResult.SUCCESS);

        // Late SUCCESS webhook arrives for User 1's expired order
        var lateOutcome = paymentStateMachine.handleCallback("evt-late-user1", orderId1, PaymentResult.SUCCESS);
        assertThat(lateOutcome.duplicate()).isFalse();
        assertThat(lateOutcome.resultingStatus()).isEqualTo(OrderStatus.REFUND_PENDING);

        String status1 = jdbc.queryForObject("SELECT status FROM orders WHERE id = :id", Map.of("id", orderId1), String.class);
        String status2 = jdbc.queryForObject("SELECT status FROM orders WHERE id = :id", Map.of("id", orderId2), String.class);
        assertThat(status1).isEqualTo(OrderStatus.REFUND_PENDING.name());
        assertThat(status2).isEqualTo(OrderStatus.PAID.name());

        Long refundEvents = jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox WHERE aggregate_id = :id AND event_type = 'RefundRequested'",
                Map.of("id", orderId1),
                Long.class);
        assertThat(refundEvents).isEqualTo(1);

        Long activeOwnersForTicket = jdbc.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE ticket_id = :tid AND status IN ('RESERVED','PAYMENT_PENDING','PAID')",
                Map.of("tid", ticketId),
                Long.class);
        assertThat(activeOwnersForTicket).isEqualTo(1);
    }
}
