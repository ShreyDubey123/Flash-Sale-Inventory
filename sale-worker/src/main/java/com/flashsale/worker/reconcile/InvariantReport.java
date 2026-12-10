package com.flashsale.worker.reconcile;

import java.time.Instant;

public record InvariantReport(
        long saleId,
        int epoch,
        long totalTickets,
        long redisAvailable,
        long redisHolds,
        long redisOverlap,
        long dbActiveOrders,
        long missingInRedisCount,
        long leakedHoldsReleased,
        boolean invariant1Ok,
        boolean invariant2Ok,
        boolean rebuildTriggered,
        Instant checkedAt
) {
    public boolean healthy() {
        return invariant1Ok && invariant2Ok && !rebuildTriggered;
    }
}
