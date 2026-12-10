package com.flashsale.worker.payment;

import com.flashsale.worker.payment.PaymentStateMachine.PaymentResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Configurable mock payment gateway. Uses orderId as idempotency key and optionally
 * simulates async delays, duplicate callbacks, and late callbacks.
 */
@Component
public class MockPaymentGateway {

    private static final Logger log = LoggerFactory.getLogger(MockPaymentGateway.class);

    private final PaymentStateMachine paymentStateMachine;
    private final boolean autoCallback;
    private final double successRate;
    private final long minDelayMs;
    private final long maxDelayMs;
    private final double duplicateRate;
    private final double lateRate;

    private final ConcurrentHashMap<UUID, Boolean> initiatedOrders = new ConcurrentHashMap<>();

    public MockPaymentGateway(
            PaymentStateMachine paymentStateMachine,
            @Value("${flashsale.payment.mock.auto-callback:true}") boolean autoCallback,
            @Value("${flashsale.payment.mock.success-rate:0.90}") double successRate,
            @Value("${flashsale.payment.mock.min-delay-ms:15}") long minDelayMs,
            @Value("${flashsale.payment.mock.max-delay-ms:60}") long maxDelayMs,
            @Value("${flashsale.payment.mock.duplicate-rate:0.05}") double duplicateRate,
            @Value("${flashsale.payment.mock.late-rate:0.02}") double lateRate) {
        this.paymentStateMachine = paymentStateMachine;
        this.autoCallback = autoCallback;
        this.successRate = successRate;
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
        this.duplicateRate = duplicateRate;
        this.lateRate = lateRate;
    }

    /**
     * Initiates a payment using orderId as the idempotency key.
     * Returns true if newly initiated, false if already seen (idempotent).
     */
    public boolean initiate(UUID orderId) {
        if (initiatedOrders.putIfAbsent(orderId, Boolean.TRUE) != null) {
            return false;
        }
        if (!autoCallback) {
            return true;
        }

        Thread.startVirtualThread(() -> simulateAsyncCallback(orderId));
        return true;
    }

    private void simulateAsyncCallback(UUID orderId) {
        try {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            long delay = (maxDelayMs > minDelayMs)
                    ? rnd.nextLong(minDelayMs, maxDelayMs + 1)
                    : minDelayMs;
            if (rnd.nextDouble() < lateRate) {
                delay += 500;
            }
            if (delay > 0) {
                Thread.sleep(delay);
            }

            PaymentResult result = rnd.nextDouble() < successRate
                    ? PaymentResult.SUCCESS
                    : PaymentResult.FAILURE;
            String eventId = "evt-" + orderId;

            paymentStateMachine.handleCallback(eventId, orderId, result);
            if (rnd.nextDouble() < duplicateRate) {
                paymentStateMachine.handleCallback(eventId, orderId, result);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.debug("Mock gateway callback error for orderId={}: {}", orderId, e.getMessage());
        }
    }
}
