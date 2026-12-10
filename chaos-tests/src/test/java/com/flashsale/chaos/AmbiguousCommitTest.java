package com.flashsale.chaos;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.api.guard.RateLimiter;
import com.flashsale.api.guard.SoldOutFlag;
import com.flashsale.api.inventory.EpochCache;
import com.flashsale.api.inventory.RedisFailoverDetector;
import com.flashsale.api.inventory.RedisInventory;
import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OutboxRepository;
import com.flashsale.api.persistence.SaleRepository;
import com.flashsale.api.service.ReservationOutcomeClassifier;
import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.common.redis.RedisKeys;
import com.flashsale.worker.reconcile.ReconciliationJob;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import eu.rekawek.toxiproxy.model.toxic.ResetPeer;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.ToxiproxyContainer;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class AmbiguousCommitTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private RateLimiter rateLimiter;

    @Autowired
    private SoldOutFlag soldOutFlag;

    @Autowired
    private EpochCache epochCache;

    @Autowired
    private RedisInventory redisInventory;

    @Autowired
    private RedisFailoverDetector failoverDetector;

    @Autowired
    private ReservationOutcomeClassifier classifier;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MeterRegistry meterRegistry;

    @Autowired
    private ReconciliationJob reconciliationJob;

    @Test
    void toxiproxyResetDuringCommitReturns202AndNeverReleasesCommittedTicket() throws Exception {
        CreateSaleResult sale = saleAdminService.createSale("Ambiguous-Commit-Sale", 5, 300);
        long saleId = sale.saleId();

        ToxiproxyContainer.ContainerProxy pgProxy = TOXIPROXY.getProxy(POSTGRES, 5432);
        String proxiedJdbcUrl = "jdbc:postgresql://" + pgProxy.getContainerIpAddress() + ":" + pgProxy.getProxyPort() + "/flashsale";

        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(proxiedJdbcUrl);
        cfg.setUsername(POSTGRES.getUsername());
        cfg.setPassword(POSTGRES.getPassword());
        cfg.setMaximumPoolSize(5);

        try (HikariDataSource proxiedDs = new HikariDataSource(cfg)) {
            NamedParameterJdbcTemplate proxiedJdbc = new NamedParameterJdbcTemplate(proxiedDs);
            SaleRepository proxiedSaleRepo = new SaleRepository(proxiedJdbc);
            OrderRepository proxiedOrderRepo = new OrderRepository(proxiedJdbc);
            OutboxRepository proxiedOutboxRepo = new OutboxRepository(proxiedJdbc);

            // Custom TransactionManager that commits on Postgres, then resets downstream TCP via Toxiproxy
            // so the JDBC client experiences an ambiguous commit + failed post-commit lookup.
            DataSourceTransactionManager proxiedTxMgr = new DataSourceTransactionManager(proxiedDs) {
                @Override
                protected void doCommit(org.springframework.transaction.support.DefaultTransactionStatus status) {
                    // Let COMMIT succeed on Postgres, then reset proxy downstream so client receives RST / fails lookup
                    super.doCommit(status);
                    try {
                        ResetPeer rst = pgProxy.toxics().resetPeer("commit-reset", ToxicDirection.DOWNSTREAM, 0);
                        // Trigger lookup failure and surface ambiguous commit exception
                        throw new org.springframework.transaction.TransactionSystemException(
                                "Simulated TCP reset during COMMIT response",
                                new java.net.SocketException("Connection reset by peer"));
                    } catch (java.io.IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            };

            ReservationService proxiedService = new ReservationService(
                    rateLimiter,
                    soldOutFlag,
                    epochCache,
                    redisInventory,
                    failoverDetector,
                    proxiedSaleRepo,
                    proxiedOrderRepo,
                    proxiedOutboxRepo,
                    new TransactionTemplate(proxiedTxMgr),
                    classifier,
                    objectMapper,
                    meterRegistry
            );

            ReservationService.ReservationOutcome outcome = proxiedService.reserve(saleId, 1001L);

            assertThat(outcome.confirming()).isTrue();
            assertThat(outcome.body().status()).isEqualTo("CONFIRMING");
            UUID orderId = outcome.body().orderId();
            String ticketId = outcome.body().ticketId();

            // Clean up Toxiproxy toxic so we can inspect normal DB state
            pgProxy.toxics().get("commit-reset").remove();

            // Verify order was actually committed in Postgres and Redis hold was NEVER released
            String dbStatus = jdbc.queryForObject(
                    "SELECT status FROM orders WHERE id = :id",
                    Map.of("id", orderId),
                    String.class);
            assertThat(dbStatus).isEqualTo("RESERVED");

            Object heldOrder = redisTemplate.opsForHash().get(RedisKeys.holdsKey(saleId, sale.epoch()), ticketId);
            assertThat(heldOrder).isEqualTo(orderId.toString());
            assertThat(redisTemplate.opsForSet().isMember(RedisKeys.availableKey(saleId, sale.epoch()), ticketId)).isFalse();

            // Polling GET /api/orders/{orderId} returns RESERVED
            ResponseEntity<Map> getResp = restTemplate.getForEntity("/api/orders/" + orderId, Map.class);
            assertThat(getResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(getResp.getBody()).containsEntry("status", "RESERVED");
        }
    }

    @Test
    void uncommittedAmbiguousHoldIsHeldDuringGraceWindowThenReleasedByReconciler() throws Exception {
        CreateSaleResult sale = saleAdminService.createSale("Ambiguous-Leak-Sale", 5, 300);
        long saleId = sale.saleId();

        ToxiproxyContainer.ContainerProxy pgProxy = TOXIPROXY.getProxy(POSTGRES, 5432);
        String proxiedJdbcUrl = "jdbc:postgresql://" + pgProxy.getContainerIpAddress() + ":" + pgProxy.getProxyPort() + "/flashsale";

        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(proxiedJdbcUrl);
        cfg.setUsername(POSTGRES.getUsername());
        cfg.setPassword(POSTGRES.getPassword());
        cfg.setMaximumPoolSize(5);

        try (HikariDataSource proxiedDs = new HikariDataSource(cfg)) {
            NamedParameterJdbcTemplate proxiedJdbc = new NamedParameterJdbcTemplate(proxiedDs);
            SaleRepository proxiedSaleRepo = new SaleRepository(proxiedJdbc);
            OrderRepository proxiedOrderRepo = new OrderRepository(proxiedJdbc);
            OutboxRepository proxiedOutboxRepo = new OutboxRepository(proxiedJdbc);

            // Simulate upstream reset during COMMIT so Postgres rolls back, and client gets 202
            DataSourceTransactionManager proxiedTxMgr = new DataSourceTransactionManager(proxiedDs) {
                @Override
                protected void doCommit(org.springframework.transaction.support.DefaultTransactionStatus status) {
                    super.doRollback(status);
                    throw new org.springframework.transaction.TransactionSystemException(
                            "Simulated upstream reset before COMMIT",
                            new java.net.SocketException("Connection reset"));
                }
            };

            ReservationService proxiedService = new ReservationService(
                    rateLimiter,
                    soldOutFlag,
                    epochCache,
                    redisInventory,
                    failoverDetector,
                    proxiedSaleRepo,
                    proxiedOrderRepo,
                    proxiedOutboxRepo,
                    new TransactionTemplate(proxiedTxMgr),
                    classifier,
                    objectMapper,
                    meterRegistry
            );

            var outcome = proxiedService.reserve(saleId, 2002L);
            assertThat(outcome.confirming()).isTrue();
            UUID orderId = outcome.body().orderId();
            String ticketId = outcome.body().ticketId();

            // Hold stays in Redis during grace window (not released in request path)
            Object heldOrder = redisTemplate.opsForHash().get(RedisKeys.holdsKey(saleId, sale.epoch()), ticketId);
            assertThat(heldOrder).isEqualTo(orderId.toString());

            // Polling GET /api/orders/{orderId} within grace window returns 200 CONFIRMING
            ResponseEntity<Map> duringGrace = restTemplate.getForEntity("/api/orders/" + orderId, Map.class);
            assertThat(duringGrace.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(duringGrace.getBody()).containsEntry("status", "CONFIRMING");

            // After grace window (5s in test config), reconciler releases the leaked hold and GET returns 404
            Thread.sleep(5100);
            var report = reconciliationJob.reconcileSale(saleId);
            assertThat(report).isNotNull();
            assertThat(report.leakedHoldsReleased()).isEqualTo(1);
            assertThat(redisTemplate.opsForSet().isMember(RedisKeys.availableKey(saleId, sale.epoch()), ticketId)).isTrue();
            assertThat(redisTemplate.opsForHash().hasKey(RedisKeys.buyersKey(saleId, sale.epoch()), "2002")).isFalse();

            ResponseEntity<Map> afterGrace = restTemplate.getForEntity("/api/orders/" + orderId, Map.class);
            assertThat(afterGrace.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        }
    }
}
