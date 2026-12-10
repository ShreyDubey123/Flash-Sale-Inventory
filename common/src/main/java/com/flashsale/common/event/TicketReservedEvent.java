package com.flashsale.common.event;

import java.time.Instant;
import java.util.UUID;

public record TicketReservedEvent(
        UUID orderId,
        long saleId,
        String ticketId,
        long userId,
        int epoch,
        Instant expiresAt
) {
}
