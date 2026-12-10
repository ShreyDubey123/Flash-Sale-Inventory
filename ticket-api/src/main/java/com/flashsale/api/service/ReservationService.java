package com.flashsale.api.service;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.api.error.GlobalExceptionHandler.DuplicateUserException;
import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import com.flashsale.api.error.GlobalExceptionHandler.RateLimitException;
import com.flashsale.api.error.GlobalExceptionHandler.SalePausedException;
import com.flashsale.api.error.GlobalExceptionHandler.SoldOutException;
import com.flashsale.api.guard.RateLimiter;
import com.flashsale.api.guard.SoldOutFlag;
import com.flashsale.api.inventory.EpochCache;
import com.flashsale.api.inventory.RedisFailoverDetector;
import com.flashsale.api.inventory.RedisInventory;
import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OutboxRepository;
import com.flashsale.api.persistence.SaleRepository;
import com.flashsale.api.persistence.SaleRepository.SaleRecord;
import com.flashsale.api.service.ReservationOutcomeClassifier.DbOutcome;
import com.flashsale.api.service.ReservationOutcomeClassifier.EpochMismatchException;
import com.flashsale.api.service.ReservationOutcomeClassifier.SaleNotOpenException;
import com.flashsale.common.event.TicketReservedEvent;
import com.flashsale.common.id.Ids;
import com.flashsale.common.model.SaleStatus;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);
    private static final int MAX_PHANTOM_RETRIES = 3;

    private final RateLimiter rateLimiter;
    private final SoldOutFlag soldOutFlag;
    private final EpochCache epochCache;
    private final RedisInventory redisInventory;
    private final RedisFailoverDetector failoverDetector;
    private final SaleRepository saleRepository;
    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final TransactionTemplate transactionTemplate;
    private final ReservationOutcomeClassifier classifier;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public ReservationService(
            RateLimiter rateLimiter,
            SoldOutFlag soldOutFlag,
            EpochCache epochCache,
            RedisInventory redisInventory,
            RedisFailoverDetector failoverDetector,
            SaleRepository saleRepository,
            OrderRepository orderRepository,
            OutboxRepository outboxRepository,
            TransactionTemplate transactionTemplate,
            ReservationOutcomeClassifier classifier,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.rateLimiter = rateLimiter;
        this.soldOutFlag = soldOutFlag;
        this.epochCache = epochCache;
        this.redisInventory = redisInventory;
        this.failoverDetector = failoverDetector;
        this.saleRepository = saleRepository;
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.transactionTemplate = transactionTemplate;
        this.classifier = classifier;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ReservationResponse(
            UUID orderId,
            String ticketId,
            Instant expiresAt,
            String status
    ) {
        public static ReservationResponse confirmed(UUID orderId, String ticketId, Instant expiresAt) {
            return new ReservationResponse(orderId, ticketId, expiresAt, null);
        }

        public static ReservationResponse confirming(UUID orderId, String ticketId, Instant expiresAt) {
            return new ReservationResponse(orderId, ticketId, expiresAt, "CONFIRMING");
        }
    }

    public record ReservationOutcome(boolean confirming, ReservationResponse body) {
    }

    public ReservationOutcome reserve(long saleId, long userId) {
        try {
            if (!rateLimiter.allow(userId)) {
                meterRegistry.counter("flashsale.reserve", "outcome", "rate_limited").increment();
                throw new RateLimitException("Rate limit exceeded for user " + userId);
            }
        } catch (RateLimitException e) {
            throw e;
        } catch (Exception e) {
            log.warn("Redis unavailable during rate limit check for user {}: {}", userId, e.getMessage());
            meterRegistry.counter("flashsale.reserve", "outcome", "redis_unavailable").increment();
            throw new SalePausedException("Inventory gate temporarily unavailable");
        }

        int initialEpoch = epochCache.getEpoch(saleId);
        if (soldOutFlag.isSoldOut(saleId, initialEpoch)) {
            meterRegistry.counter("flashsale.reserve", "outcome", "sold_out_fast").increment();
            throw new SoldOutException("Sale " + saleId + " is sold out");
        }

        int phantomRetries = 0;
        boolean epochRetryUsed = false;

        while (true) {
            UUID orderId = Ids.newOrderId();
            int epoch = epochCache.getEpoch(saleId);

            String luaResult;
            try {
                luaResult = redisInventory.reserve(saleId, epoch, userId, orderId);
            } catch (Exception e) {
                log.warn("Redis reserve failed for saleId={} epoch={}: {}", saleId, epoch, e.getMessage());
                meterRegistry.counter("flashsale.reserve", "outcome", "redis_unavailable").increment();
                throw new SalePausedException("Inventory gate temporarily unavailable");
            }

            if ("SOLD_OUT".equals(luaResult)) {
                soldOutFlag.markSoldOut(saleId);
                meterRegistry.counter("flashsale.reserve", "outcome", "sold_out").increment();
                throw new SoldOutException("Sale " + saleId + " is sold out");
            }
            if ("DUPLICATE".equals(luaResult)) {
                meterRegistry.counter("flashsale.reserve", "outcome", "duplicate_redis").increment();
                throw new DuplicateUserException("User " + userId + " already has an active reservation");
            }

            String ticketId = luaResult;
            Instant expiresAt = Instant.now().plusSeconds(300);
            AtomicBoolean insertAttempted = new AtomicBoolean(false);

            try {
                Instant committedExpiry = transactionTemplate.execute(status -> {
                    saleRepository.acquireAdvisoryLockShared(saleId);
                    SaleRecord sale = saleRepository.findById(saleId)
                            .orElseThrow(() -> new NotFoundException("Sale not found: " + saleId));

                    if (sale.status() != SaleStatus.OPEN) {
                        throw new SaleNotOpenException("Sale " + saleId + " is " + sale.status());
                    }
                    if (sale.epoch() != epoch) {
                        throw new EpochMismatchException(
                                "Epoch mismatch for sale " + saleId + ": request=" + epoch + ", db=" + sale.epoch());
                    }

                    Instant expiry = Instant.now().plusSeconds(sale.holdSeconds());
                    insertAttempted.set(true);
                    orderRepository.insertReserved(orderId, saleId, ticketId, userId, epoch, expiry);

                    String payload = serializeEvent(new TicketReservedEvent(orderId, saleId, ticketId, userId, epoch, expiry));
                    outboxRepository.insert(orderId, "TicketReserved", payload);
                    return expiry;
                });

                meterRegistry.counter("flashsale.reserve", "outcome", "success").increment();
                return new ReservationOutcome(false, ReservationResponse.confirmed(
                        orderId, ticketId, committedExpiry != null ? committedExpiry : expiresAt));

            } catch (Throwable ex) {
                DbOutcome outcome = classifier.classify(ex, insertAttempted.get());
                switch (outcome) {
                    case UQ_ACTIVE_TICKET -> {
                        safeAbandon(saleId, epoch, ticketId, userId, orderId);
                        failoverDetector.triggerImmediateReconciliation(saleId);
                        meterRegistry.counter("flashsale.reserve", "outcome", "phantom_ticket").increment();
                        phantomRetries++;
                        if (phantomRetries < MAX_PHANTOM_RETRIES) {
                            continue;
                        }
                        throw new SalePausedException("Inventory drift detected; please retry");
                    }
                    case UQ_ACTIVE_USER -> {
                        safeRelease(saleId, epoch, ticketId, userId, orderId);
                        meterRegistry.counter("flashsale.reserve", "outcome", "duplicate_db").increment();
                        throw new DuplicateUserException("User " + userId + " already has an active reservation");
                    }
                    case EPOCH_MISMATCH -> {
                        safeRelease(saleId, epoch, ticketId, userId, orderId);
                        epochCache.invalidate(saleId);
                        meterRegistry.counter("flashsale.reserve", "outcome", "epoch_mismatch").increment();
                        if (!epochRetryUsed) {
                            epochRetryUsed = true;
                            continue;
                        }
                        throw new SalePausedException("Sale epoch refreshed; please retry");
                    }
                    case SALE_NOT_OPEN -> {
                        safeRelease(saleId, epoch, ticketId, userId, orderId);
                        meterRegistry.counter("flashsale.reserve", "outcome", "paused").increment();
                        throw new SalePausedException("Sale " + saleId + " is not open");
                    }
                    case SALE_NOT_FOUND -> {
                        safeRelease(saleId, epoch, ticketId, userId, orderId);
                        throw new NotFoundException("Sale not found: " + saleId);
                    }
                    case AMBIGUOUS_COMMIT -> {
                        // NEVER release in the request path on ambiguous commit!
                        log.warn("Ambiguous DB commit for orderId={} saleId={} ticketId={}; checking existence",
                                orderId, saleId, ticketId);
                        try {
                            if (orderRepository.existsById(orderId)) {
                                meterRegistry.counter("flashsale.reserve", "outcome", "ambiguous_confirmed").increment();
                                return new ReservationOutcome(false, ReservationResponse.confirmed(orderId, ticketId, expiresAt));
                            }
                        } catch (Exception lookupEx) {
                            log.warn("Post-ambiguous-commit lookup failed for orderId={}: {}", orderId, lookupEx.getMessage());
                        }
                        meterRegistry.counter("flashsale.reserve", "outcome", "ambiguous_confirming").increment();
                        return new ReservationOutcome(true, ReservationResponse.confirming(orderId, ticketId, expiresAt));
                    }
                    case DEFINITE_ROLLBACK -> {
                        safeRelease(saleId, epoch, ticketId, userId, orderId);
                        meterRegistry.counter("flashsale.reserve", "outcome", "rollback_error").increment();
                        if (ex instanceof RuntimeException re) {
                            throw re;
                        }
                        throw new IllegalStateException("Reservation transaction failed", ex);
                    }
                }
            }
        }
    }

    private void safeRelease(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        try {
            redisInventory.release(saleId, epoch, ticketId, userId, orderId);
        } catch (Exception e) {
            log.warn("Failed fenced Redis release for orderId={} ticketId={}: {}", orderId, ticketId, e.getMessage());
        }
    }

    private void safeAbandon(long saleId, int epoch, String ticketId, long userId, UUID orderId) {
        try {
            redisInventory.abandon(saleId, epoch, ticketId, userId, orderId);
        } catch (Exception e) {
            log.warn("Failed fenced Redis abandon for orderId={} ticketId={}: {}", orderId, ticketId, e.getMessage());
        }
    }

    private String serializeEvent(TicketReservedEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize TicketReservedEvent", e);
        }
    }
}
