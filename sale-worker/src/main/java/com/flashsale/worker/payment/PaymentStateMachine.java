package com.flashsale.worker.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.common.event.OrderPaidEvent;
import com.flashsale.common.event.RefundRequestedEvent;
import com.flashsale.common.model.OrderStatus;
import com.flashsale.common.redis.LuaScripts;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentStateMachine {

    private static final Logger log = LoggerFactory.getLogger(PaymentStateMachine.class);

    public enum PaymentResult {
        SUCCESS,
        FAILURE
    }

    public enum TransitionAction {
        TO_PAID,
        TO_FAILED_AND_RELEASE,
        TO_REFUND_PENDING,
        NO_OP
    }

    public record CallbackOutcome(
            boolean duplicate,
            OrderStatus resultingStatus,
            boolean releasedTicket,
            String message
    ) {
        public static CallbackOutcome duplicateCallback() {
            return new CallbackOutcome(true, null, false, "Duplicate providerEventId");
        }
    }

    private record TransitionRow(long saleId, String ticketId, long userId, int epoch) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate transactionTemplate;
    private final LuaScripts luaScripts;
    private final ObjectMapper objectMapper;

    public PaymentStateMachine(
            NamedParameterJdbcTemplate jdbc,
            TransactionTemplate transactionTemplate,
            LuaScripts luaScripts,
            ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.transactionTemplate = transactionTemplate;
        this.luaScripts = luaScripts;
        this.objectMapper = objectMapper;
    }

    /**
     * Pure state-transition decision function for unit testing and validation.
     */
    public static TransitionAction nextTransition(OrderStatus current, PaymentResult result) {
        if (current == null || result == null) {
            return TransitionAction.NO_OP;
        }
        return switch (result) {
            case SUCCESS -> switch (current) {
                case RESERVED, PAYMENT_PENDING -> TransitionAction.TO_PAID;
                case EXPIRED -> TransitionAction.TO_REFUND_PENDING;
                default -> TransitionAction.NO_OP;
            };
            case FAILURE -> switch (current) {
                case RESERVED, PAYMENT_PENDING -> TransitionAction.TO_FAILED_AND_RELEASE;
                default -> TransitionAction.NO_OP;
            };
        };
    }

    public boolean markPaymentPending(UUID orderId) {
        String sql = """
                UPDATE orders
                SET status = 'PAYMENT_PENDING', updated_at = now()
                WHERE id = :orderId AND status = 'RESERVED'
                """;
        int updated = jdbc.update(sql, Map.of("orderId", orderId));
        return updated == 1;
    }

    public boolean markRefunded(UUID orderId) {
        String sql = """
                UPDATE orders
                SET status = 'REFUNDED', updated_at = now()
                WHERE id = :orderId AND status = 'REFUND_PENDING'
                """;
        return jdbc.update(sql, Map.of("orderId", orderId)) == 1;
    }

    public CallbackOutcome handleCallback(String providerEventId, UUID orderId, PaymentResult result) {
        record TxResult(CallbackOutcome outcome, TransitionRow toRelease) {}

        TxResult txResult = transactionTemplate.execute(status -> {
            String dedupeSql = """
                    INSERT INTO payment_events (provider_event_id, order_id, result)
                    VALUES (:eventId, :orderId, :result)
                    ON CONFLICT (provider_event_id) DO NOTHING
                    """;
            int inserted = jdbc.update(dedupeSql, new MapSqlParameterSource()
                    .addValue("eventId", providerEventId)
                    .addValue("orderId", orderId)
                    .addValue("result", result.name()));
            if (inserted == 0) {
                return new TxResult(CallbackOutcome.duplicateCallback(), null);
            }

            if (result == PaymentResult.SUCCESS) {
                Optional<TransitionRow> paid = casUpdateReturning(
                        orderId,
                        "PAID",
                        "('RESERVED', 'PAYMENT_PENDING')"
                );
                if (paid.isPresent()) {
                    TransitionRow row = paid.get();
                    String payload = serialize(new OrderPaidEvent(
                            orderId, row.saleId(), row.ticketId(), row.userId(), Instant.now()));
                    insertOutbox(orderId, "OrderPaid", payload);
                    return new TxResult(new CallbackOutcome(false, OrderStatus.PAID, false, "Order marked PAID"), null);
                }

                Optional<TransitionRow> lateRefund = casUpdateReturning(
                        orderId,
                        "REFUND_PENDING",
                        "('EXPIRED')"
                );
                if (lateRefund.isPresent()) {
                    TransitionRow row = lateRefund.get();
                    String payload = serialize(new RefundRequestedEvent(
                            orderId, row.saleId(), row.ticketId(), row.userId(), providerEventId, Instant.now()));
                    insertOutbox(orderId, "RefundRequested", payload);
                    return new TxResult(new CallbackOutcome(
                            false, OrderStatus.REFUND_PENDING, false, "Late SUCCESS on EXPIRED order -> REFUND_PENDING"), null);
                }

                OrderStatus current = findStatus(orderId).orElse(null);
                return new TxResult(new CallbackOutcome(false, current, false, "No transition applied"), null);
            }

            // FAILURE path
            Optional<TransitionRow> failed = casUpdateReturning(
                    orderId,
                    "FAILED",
                    "('RESERVED', 'PAYMENT_PENDING')"
            );
            if (failed.isPresent()) {
                return new TxResult(
                        new CallbackOutcome(false, OrderStatus.FAILED, true, "Order marked FAILED; releasing ticket"),
                        failed.get());
            }

            OrderStatus current = findStatus(orderId).orElse(null);
            return new TxResult(new CallbackOutcome(false, current, false, "No transition applied"), null);
        });

        if (txResult == null) {
            throw new IllegalStateException("Transaction returned null");
        }

        if (txResult.toRelease() != null) {
            TransitionRow row = txResult.toRelease();
            try {
                luaScripts.evalshaRelease(row.saleId(), row.epoch(), row.ticketId(), row.userId(), orderId);
            } catch (Exception e) {
                log.warn("Failed fenced Redis release after payment FAILURE for orderId={}: {}", orderId, e.getMessage());
            }
        }
        return txResult.outcome();
    }

    private Optional<TransitionRow> casUpdateReturning(UUID orderId, String newStatus, String expectedStatusListSql) {
        String sql = """
                UPDATE orders
                SET status = :newStatus, updated_at = now()
                WHERE id = :orderId AND status IN %s
                RETURNING sale_id, ticket_id, user_id, epoch
                """.formatted(expectedStatusListSql);
        List<TransitionRow> rows = jdbc.query(sql, Map.of("orderId", orderId, "newStatus", newStatus),
                (rs, rowNum) -> new TransitionRow(
                        rs.getLong("sale_id"),
                        rs.getString("ticket_id"),
                        rs.getLong("user_id"),
                        rs.getInt("epoch")
                ));
        return rows.stream().findFirst();
    }

    private Optional<OrderStatus> findStatus(UUID orderId) {
        List<String> rows = jdbc.queryForList(
                "SELECT status FROM orders WHERE id = :orderId",
                Map.of("orderId", orderId),
                String.class);
        return rows.stream().findFirst().map(OrderStatus::valueOf);
    }

    private void insertOutbox(UUID aggregateId, String eventType, String payloadJson) {
        String sql = """
                INSERT INTO outbox (aggregate_id, event_type, payload)
                VALUES (:aggregateId, :eventType, CAST(:payload AS jsonb))
                """;
        jdbc.update(sql, Map.of(
                "aggregateId", aggregateId,
                "eventType", eventType,
                "payload", payloadJson
        ));
    }

    private String serialize(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize event", e);
        }
    }
}
