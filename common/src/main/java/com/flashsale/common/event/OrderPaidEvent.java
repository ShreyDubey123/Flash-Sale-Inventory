package com.flashsale.common.event;

import java.time.Instant;
import java.util.UUID;

public record OrderPaidEvent(
        UUID orderId,
        long saleId,
        String ticketId,
        long userId,
        Instant paidAt
) {
}
