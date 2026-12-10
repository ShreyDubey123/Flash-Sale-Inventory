package com.flashsale.common.event;

import java.time.Instant;
import java.util.UUID;

public record RefundRequestedEvent(
        UUID orderId,
        long saleId,
        String ticketId,
        long userId,
        String providerEventId,
        Instant requestedAt
) {
}
