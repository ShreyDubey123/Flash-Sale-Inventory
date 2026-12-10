package com.flashsale.common.model;

/**
 * Lifecycle states of an order row in PostgreSQL.
 */
public enum OrderStatus {
    RESERVED,
    PAYMENT_PENDING,
    PAID,
    FAILED,
    EXPIRED,
    REFUND_PENDING,
    REFUNDED;

    public boolean isActive() {
        return this == RESERVED || this == PAYMENT_PENDING || this == PAID;
    }

    public boolean isTerminal() {
        return this == PAID || this == FAILED || this == EXPIRED || this == REFUNDED;
    }
}
