package com.flashsale.api.persistence;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
public class OutboxRepository {

    private final NamedParameterJdbcTemplate jdbc;

    public OutboxRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID aggregateId, String eventType, String payloadJson) {
        String sql = """
                INSERT INTO outbox (aggregate_id, event_type, payload)
                VALUES (:aggregateId, :eventType, CAST(:payload AS jsonb))
                """;
        MapSqlParameterSource params = new MapSqlParameterSource()
                .addValue("aggregateId", aggregateId)
                .addValue("eventType", eventType)
                .addValue("payload", payloadJson);
        jdbc.update(sql, params);
    }
}
