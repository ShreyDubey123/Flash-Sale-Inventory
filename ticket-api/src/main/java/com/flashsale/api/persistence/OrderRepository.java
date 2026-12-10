package com.flashsale.api.persistence;

import com.flashsale.common.model.OrderStatus;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {

    private final NamedParameterJdbcTemplate jdbc;

    public OrderRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public record OrderRecord(
            UUID id,
            long saleId,
            String ticketId,
            long userId,
            int epoch,
            OrderStatus status,
            Instant expiresAt,
            Instant createdAt,
            Instant updatedAt
    ) {
    }

    public record OrderCounts(long soldCount, long heldCount) {
    }

    public void insertReserved(UUID orderId, long saleId, String ticketId, long userId, int epoch, Instant expiresAt) {
        String sql = """
                INSERT INTO orders (id, sale_id, ticket_id, user_id, epoch, status, expires_at)
                VALUES (:id, :saleId, :ticketId, :userId, :epoch, 'RESERVED', :expiresAt)
                """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("id", orderId)
                .addValue("saleId", saleId)
                .addValue("ticketId", ticketId)
                .addValue("userId", userId)
                .addValue("epoch", epoch)
                .addValue("expiresAt", Timestamp.from(expiresAt));
        jdbc.update(sql, params);
    }

    public boolean existsById(UUID orderId) {
        String sql = "SELECT 1 FROM orders WHERE id = :id";
        List<Integer> rows = jdbc.queryForList(sql, Map.of("id", orderId), Integer.class);
        return !rows.isEmpty();
    }

    public Optional<OrderRecord> findById(UUID orderId) {
        String sql = """
                SELECT id, sale_id, ticket_id, user_id, epoch, status, expires_at, created_at, updated_at
                FROM orders
                WHERE id = :id
                """;
        List<OrderRecord> rows = jdbc.query(sql, Map.of("id", orderId), (rs, rowNum) -> new OrderRecord(
                rs.getObject("id", UUID.class),
                rs.getLong("sale_id"),
                rs.getString("ticket_id"),
                rs.getLong("user_id"),
                rs.getInt("epoch"),
                OrderStatus.valueOf(rs.getString("status")),
                rs.getTimestamp("expires_at").toInstant(),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        ));
        return rows.stream().findFirst();
    }

    public List<OrderRecord> findActiveBySale(long saleId) {
        String sql = """
                SELECT id, sale_id, ticket_id, user_id, epoch, status, expires_at, created_at, updated_at
                FROM orders
                WHERE sale_id = :saleId
                  AND status IN ('RESERVED', 'PAYMENT_PENDING', 'PAID')
                """;
        return jdbc.query(sql, Map.of("saleId", saleId), (rs, rowNum) -> new OrderRecord(
                rs.getObject("id", UUID.class),
                rs.getLong("sale_id"),
                rs.getString("ticket_id"),
                rs.getLong("user_id"),
                rs.getInt("epoch"),
                OrderStatus.valueOf(rs.getString("status")),
                rs.getTimestamp("expires_at").toInstant(),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        ));
    }

    public OrderCounts countStatsBySale(long saleId) {
        String sql = """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'PAID') AS sold_count,
                    COUNT(*) FILTER (WHERE status IN ('RESERVED', 'PAYMENT_PENDING')) AS held_count
                FROM orders
                WHERE sale_id = :saleId
                """;
        return jdbc.queryForObject(sql, Map.of("saleId", saleId), (rs, rowNum) ->
                new OrderCounts(rs.getLong("sold_count"), rs.getLong("held_count")));
    }
}
