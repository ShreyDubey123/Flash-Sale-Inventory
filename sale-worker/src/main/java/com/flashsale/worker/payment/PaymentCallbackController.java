package com.flashsale.worker.payment;

import com.flashsale.worker.payment.PaymentStateMachine.CallbackOutcome;
import com.flashsale.worker.payment.PaymentStateMachine.PaymentResult;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/payments")
public class PaymentCallbackController {

    private final PaymentStateMachine paymentStateMachine;

    public PaymentCallbackController(PaymentStateMachine paymentStateMachine) {
        this.paymentStateMachine = paymentStateMachine;
    }

    public record PaymentCallbackRequest(
            @NotBlank String providerEventId,
            @NotNull UUID orderId,
            @NotNull PaymentResult result
    ) {
    }

    @PostMapping("/callback")
    public ResponseEntity<CallbackOutcome> callback(@Valid @RequestBody PaymentCallbackRequest request) {
        CallbackOutcome outcome = paymentStateMachine.handleCallback(
                request.providerEventId(), request.orderId(), request.result());
        return ResponseEntity.ok(outcome);
    }
}
