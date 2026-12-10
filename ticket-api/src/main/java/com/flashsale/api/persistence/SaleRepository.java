package com.flashsale.api.persistence;

import com.flashsale.common.model.SaleStatus;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Repository
public class SaleRepository {

    private final NamedParameterJdbcTemplate jdbc;

    public SaleRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public record SaleRecord(
            long id,
            String name,
            SaleStatus status,
            int epoch,
            int holdSeconds,
            Instant createdAt
    ) {
    }

    public Optional<SaleRecord> findById(long saleId) {
        String sql = """
                SELECT id, name, status, epoch, hold_seconds, created_at
                FROM sales
                WHERE id = :saleId
                """;
        List<SaleRecord> rows = jdbc.query(sql, Map.of("saleId", saleId), (rs, rowNum) -> new SaleRecord(
                rs.getLong("id"),
                rs.getString("name"),
                SaleStatus.valueOf(rs.getString("status")),
                rs.getInt("epoch"),
                rs.getInt("hold_seconds"),
                rs.getTimestamp("created_at").toInstant()
        ));
        return rows.stream().findFirst();
    }

    public List<Long> findAllOpenSaleIds() {
        String sql = "SELECT id FROM sales WHERE status = 'OPEN' ORDER BY id";
        return jdbc.queryForList(sql, Map.of(), Long.class);
    }

    public long nextSaleId() {
        jdbc.queryForObject("SELECT pg_advisory_xact_lock(0)", Map.of(), Object.class);
        Long next = jdbc.queryForObject("SELECT COALESCE(MAX(id), 0) + 1 FROM sales", Map.of(), Long.class);
        return next == null ? 1L : next;
    }

    public void insertDraftSale(long saleId, String name, int holdSeconds) {
        String sql = """
                INSERT INTO sales (id, name, status, epoch, hold_seconds)
                VALUES (:id, :name, 'DRAFT', 0, :holdSeconds)
                """;
        jdbc.update(sql, Map.of(
                "id", saleId,
                "name", name,
                "holdSeconds", holdSeconds
        ));
    }

    public void batchInsertTickets(long saleId, List<String> ticketIds) {
        String sql = "INSERT INTO tickets (ticket_id, sale_id) VALUES (:ticketId, :saleId)";
        MapSqlParameterSource[] params = ticketIds.stream()
                .map(ticketId -> new MapSqlParameterSource()
                        .addValue("ticketId", ticketId)
                        .addValue("saleId", saleId))
                .toArray(MapSqlParameterSource[]::new);
        jdbc.batchUpdate(sql, params);
    }

    public List<String> findTicketIdsBySale(long saleId) {
        String sql = "SELECT ticket_id FROM tickets WHERE sale_id = :saleId ORDER BY ticket_id";
        return jdbc.queryForList(sql, Map.of("saleId", saleId), String.class);
    }

    public long countTickets(long saleId) {
        String sql = "SELECT COUNT(*) FROM tickets WHERE sale_id = :saleId";
        Long count = jdbc.queryForObject(sql, Map.of("saleId", saleId), Long.class);
        return count == null ? 0L : count;
    }

    public void acquireAdvisoryLockShared(long saleId) {
        jdbc.queryForObject("SELECT pg_advisory_xact_lock_shared(:saleId)", Map.of("saleId", saleId), Object.class);
    }

    public void acquireAdvisoryLockExclusive(long saleId) {
        jdbc.queryForObject("SELECT pg_advisory_xact_lock(:saleId)", Map.of("saleId", saleId), Object.class);
    }

    public int pauseAndIncrementEpoch(long saleId) {
        String sql = """
                UPDATE sales
                SET status = 'PAUSED', epoch = epoch + 1
                WHERE id = :saleId
                RETURNING epoch
                """;
        Integer newEpoch = jdbc.queryForObject(sql, Map.of("saleId", saleId), Integer.class);
        if (newEpoch == null) {
            throw new IllegalArgumentException("Sale not found: " + saleId);
        }
        return newEpoch;
    }

    public void openSale(long saleId) {
        String sql = "UPDATE sales SET status = 'OPEN' WHERE id = :saleId";
        jdbc.update(sql, Map.of("saleId", saleId));
    }
}
