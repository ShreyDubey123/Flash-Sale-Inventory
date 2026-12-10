package com.flashsale.worker.outbox;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final TransactionTemplate transactionTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Map<String, String> eventTopics;

    public OutboxRelay(
            NamedParameterJdbcTemplate jdbc,
            TransactionTemplate transactionTemplate,
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${flashsale.topics.ticket-reserved:ticket-reserved}") String ticketReservedTopic,
            @Value("${flashsale.topics.order-paid:order-paid}") String orderPaidTopic,
            @Value("${flashsale.topics.order-expired:order-expired}") String orderExpiredTopic,
            @Value("${flashsale.topics.refund-requested:refund-requested}") String refundRequestedTopic) {
        this.jdbc = jdbc;
        this.transactionTemplate = transactionTemplate;
        this.kafkaTemplate = kafkaTemplate;
        this.eventTopics = Map.of(
                "TicketReserved", ticketReservedTopic,
                "OrderPaid", orderPaidTopic,
                "OrderExpired", orderExpiredTopic,
                "RefundRequested", refundRequestedTopic
        );
    }

    private record OutboxRow(long id, UUID aggregateId, String eventType, String payload) {
    }

    @Scheduled(fixedDelay = 100)
    public void relayBatch() {
        int published;
        do {
            published = publishOneBatch();
        } while (published == 200);
    }

    public int publishOneBatch() {
        Integer count = transactionTemplate.execute(status -> {
            String selectSql = """
                    SELECT id, aggregate_id, event_type, payload::text AS payload
                    FROM outbox
                    WHERE published_at IS NULL
                    ORDER BY id
                    LIMIT 200
                    FOR UPDATE SKIP LOCKED
                    """;
            List<OutboxRow> rows = jdbc.query(selectSql, Map.of(), (rs, rowNum) -> new OutboxRow(
                    rs.getLong("id"),
                    rs.getObject("aggregate_id", UUID.class),
                    rs.getString("event_type"),
                    rs.getString("payload")
            ));

            if (rows.isEmpty()) {
                return 0;
            }

            List<Long> publishedIds = new ArrayList<>(rows.size());
            for (OutboxRow row : rows) {
                String topic = eventTopics.get(row.eventType());
                if (topic == null) {
                    log.warn("Skipping unknown outbox event_type={} id={}", row.eventType(), row.id());
                    publishedIds.add(row.id());
                    continue;
                }
                try {
                    kafkaTemplate.send(topic, row.aggregateId().toString(), row.payload())
                            .get(5, TimeUnit.SECONDS);
                    publishedIds.add(row.id());
                } catch (Exception e) {
                    log.warn("Kafka publish failed for outbox id={} topic={}: {}", row.id(), topic, e.getMessage());
                    break;
                }
            }

            if (!publishedIds.isEmpty()) {
                String updateSql = "UPDATE outbox SET published_at = now() WHERE id IN (:ids)";
                jdbc.update(updateSql, new MapSqlParameterSource("ids", publishedIds));
            }
            return publishedIds.size();
        });
        return count == null ? 0 : count;
    }
}
