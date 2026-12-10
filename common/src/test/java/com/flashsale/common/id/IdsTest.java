package com.flashsale.common.id;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class IdsTest {

    @Test
    void newOrderIdIsUuidV7WithExtractableTimestamp() {
        Instant before = Instant.now().minusMillis(5);
        UUID orderId = Ids.newOrderId();
        Instant after = Instant.now().plusMillis(5);

        assertThat(orderId.version()).isEqualTo(7);
        Instant extracted = Ids.extractTimestamp(orderId);
        assertThat(extracted).isBetween(before, after);

        assertThat(Ids.isOlderThan(orderId, Duration.ofSeconds(10), extracted.plusSeconds(9))).isFalse();
        assertThat(Ids.isOlderThan(orderId, Duration.ofSeconds(10), extracted.plusSeconds(10))).isTrue();
    }
}
