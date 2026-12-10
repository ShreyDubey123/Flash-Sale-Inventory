package com.flashsale.worker.expiry;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.common.event.OrderExpiredEvent;
import com.flashsale.common.redis.LuaScripts;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Component
public class ExpirySweeper {

    private static final Logger log = LoggerFactory.getLogger(ExpirySweeper.class);

    public record ExpiredRow(UUID id, long saleId, String ticketId, long userId, int epoch) {
    }

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate transactionTemplate;
    private final LuaScripts luaScripts;
    private final ObjectMapper objectMapper;

    public ExpirySweeper(
            NamedParameterJdbcTemplate jdbc,
            TransactionTemplate transactionTemplate,
            LuaScripts luaScripts,
            ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.transactionTemplate = transactionTemplate;
        this.luaScripts = luaScripts;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelay = 1000)
    public void sweepAll() {
        List<Long> saleIds = jdbc.queryForList(
                """
                SELECT DISTINCT sale_id
                FROM orders
                WHERE status IN ('RESERVED', 'PAYMENT_PENDING')
                  AND expires_at < now()
                """,
                Map.of(),
                Long.class
        );
        for (long saleId : saleIds) {
            sweepSale(saleId);
        }
    }

    public int sweepSale(long saleId) {
        int totalReleased = 0;
        while (true) {
            List<ExpiredRow> expired = transactionTemplate.execute(status -> {
                jdbc.queryForObject("SELECT pg_advisory_xact_lock_shared(:saleId)", Map.of("saleId", saleId), Object.class);

                String sql = """
                        WITH c AS (
                            SELECT id FROM orders
                            WHERE sale_id = :saleId
                              AND status IN ('RESERVED', 'PAYMENT_PENDING')
                              AND expires_at < now()
                            ORDER BY expires_at
                            LIMIT 500
                            FOR UPDATE SKIP LOCKED
                        )
                        UPDATE orders o
                        SET status = 'EXPIRED', updated_at = now()
                        FROM c
                        WHERE o.id = c.id
                        RETURNING o.id, o.sale_id, o.ticket_id, o.user_id, o.epoch
                        """;

                List<ExpiredRow> rows = jdbc.query(sql, Map.of("saleId", saleId), (rs, rowNum) -> new ExpiredRow(
                        rs.getObject("id", UUID.class),
                        rs.getLong("sale_id"),
                        rs.getString("ticket_id"),
                        rs.getLong("user_id"),
                        rs.getInt("epoch")
                ));

                if (!rows.isEmpty()) {
                    Instant now = Instant.now();
                    String outboxSql = """
                            INSERT INTO outbox (aggregate_id, event_type, payload)
                            VALUES (:aggregateId, 'OrderExpired', CAST(:payload AS jsonb))
                            """;
                    MapSqlParameterSource[] batch = rows.stream()
                            .map(r -> new MapSqlParameterSource()
                                    .addValue("aggregateId", r.id())
                                    .addValue("payload", serialize(new OrderExpiredEvent(
                                            r.id(), r.saleId(), r.ticketId(), r.userId(), r.epoch(), now))))
                            .toArray(MapSqlParameterSource[]::new);
                    jdbc.batchUpdate(outboxSql, batch);
                }
                return rows;
            });

            if (expired == null || expired.isEmpty()) {
                break;
            }

            // Fenced Redis release strictly AFTER Postgres commit
            for (ExpiredRow row : expired) {
                try {
                    luaScripts.evalshaRelease(row.saleId(), row.epoch(), row.ticketId(), row.userId(), row.id());
                } catch (Exception e) {
                    log.warn("Failed fenced release after expiry for orderId={}: {}", row.id(), e.getMessage());
                }
            }
            totalReleased += expired.size();
            if (expired.size() < 500) {
                break;
            }
        }
        return totalReleased;
    }

    private String serialize(OrderExpiredEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize OrderExpiredEvent", e);
        }
    }
}
