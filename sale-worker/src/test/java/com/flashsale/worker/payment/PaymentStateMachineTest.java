package com.flashsale.worker.payment;

import com.flashsale.common.model.OrderStatus;
import com.flashsale.worker.payment.PaymentStateMachine.PaymentResult;
import com.flashsale.worker.payment.PaymentStateMachine.TransitionAction;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentStateMachineTest {

    @Test
    void successFromReservedOrPaymentPendingTransitionsToPaid() {
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.RESERVED, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.TO_PAID);
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.PAYMENT_PENDING, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.TO_PAID);
    }

    @Test
    void lateSuccessAfterExpiredTransitionsToRefundPending() {
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.EXPIRED, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.TO_REFUND_PENDING);
    }

    @Test
    void failureFromActiveHoldTransitionsToFailedAndReleases() {
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.RESERVED, PaymentResult.FAILURE))
                .isEqualTo(TransitionAction.TO_FAILED_AND_RELEASE);
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.PAYMENT_PENDING, PaymentResult.FAILURE))
                .isEqualTo(TransitionAction.TO_FAILED_AND_RELEASE);
    }

    @Test
    void terminalStatesAreNoOps() {
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.PAID, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.NO_OP);
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.PAID, PaymentResult.FAILURE))
                .isEqualTo(TransitionAction.NO_OP);
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.FAILED, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.NO_OP);
        assertThat(PaymentStateMachine.nextTransition(OrderStatus.REFUNDED, PaymentResult.SUCCESS))
                .isEqualTo(TransitionAction.NO_OP);
    }
}
