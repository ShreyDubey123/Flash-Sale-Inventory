package com.flashsale.common.id;

import com.github.f4b6a3.uuid.UuidCreator;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Generates UUIDv7 fencing tokens and extracts their embedded Unix epoch timestamp.
 */
public final class Ids {

    private Ids() {
    }

    public static UUID newOrderId() {
        return UuidCreator.getTimeOrderedEpoch();
    }

    /**
     * Extracts the 48-bit Unix epoch millisecond timestamp encoded in a UUIDv7.
     */
    public static Instant extractTimestamp(UUID uuidv7) {
        if (uuidv7 == null) {
            throw new IllegalArgumentException("uuidv7 must not be null");
        }
        if (uuidv7.version() != 7) {
            throw new IllegalArgumentException("Expected UUIDv7, got version " + uuidv7.version());
        }
        long epochMillis = uuidv7.getMostSignificantBits() >>> 16;
        return Instant.ofEpochMilli(epochMillis);
    }

    public static Duration age(UUID uuidv7, Instant now) {
        Instant created = extractTimestamp(uuidv7);
        Duration d = Duration.between(created, now);
        return d.isNegative() ? Duration.ZERO : d;
    }

    public static boolean isOlderThan(UUID uuidv7, Duration window, Instant now) {
        return age(uuidv7, now).compareTo(window) >= 0;
    }
}
