package com.flashsale.api.service;

import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import com.flashsale.api.inventory.InventoryRebuilder;
import com.flashsale.api.inventory.RedisInventory;
import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OrderRepository.OrderCounts;
import com.flashsale.api.persistence.OrderRepository.OrderRecord;
import com.flashsale.api.persistence.SaleRepository;
import com.flashsale.api.persistence.SaleRepository.SaleRecord;
import com.flashsale.common.model.SaleStatus;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class SaleAdminService {

    private static final int DEFAULT_HOLD_SECONDS = 300;

    private final SaleRepository saleRepository;
    private final OrderRepository orderRepository;
    private final RedisInventory redisInventory;
    private final InventoryRebuilder inventoryRebuilder;
    private final TransactionTemplate transactionTemplate;

    public SaleAdminService(
            SaleRepository saleRepository,
            OrderRepository orderRepository,
            RedisInventory redisInventory,
            InventoryRebuilder inventoryRebuilder,
            TransactionTemplate transactionTemplate) {
        this.saleRepository = saleRepository;
        this.orderRepository = orderRepository;
        this.redisInventory = redisInventory;
        this.inventoryRebuilder = inventoryRebuilder;
        this.transactionTemplate = transactionTemplate;
    }

    public record CreateSaleResult(long saleId, String name, int totalTickets, int epoch, SaleStatus status) {
    }

    public record RebuildResult(long saleId, int epoch, SaleStatus status) {
    }

    public record SaleStats(
            long saleId,
            String name,
            SaleStatus status,
            int epoch,
            long totalTickets,
            long soldCount,
            long heldCount,
            long availableCount
    ) {
    }

    public record InvariantsSummary(
            long saleId,
            int epoch,
            SaleStatus status,
            long totalTickets,
            long redisAvailable,
            long redisHolds,
            long redisOverlap,
            long dbActiveOrders,
            long missingInRedisHolds,
            boolean invariant1Ok,
            boolean invariant2Ok,
            boolean healthy
    ) {
    }

    public CreateSaleResult createSale(String name, int totalTickets, Integer holdSeconds) {
        if (totalTickets <= 0) {
            throw new IllegalArgumentException("totalTickets must be positive");
        }
        int effectiveHoldSeconds = (holdSeconds != null && holdSeconds > 0) ? holdSeconds : DEFAULT_HOLD_SECONDS;

        long saleId = transactionTemplate.execute(status -> {
            long id = saleRepository.nextSaleId();
            saleRepository.insertDraftSale(id, name, effectiveHoldSeconds);

            int width = Math.max(5, String.valueOf(totalTickets).length());
            String format = "S%d-T%0" + width + "d";
            List<String> ticketIds = new ArrayList<>(totalTickets);
            for (int i = 1; i <= totalTickets; i++) {
                ticketIds.add(String.format(format, id, i));
            }
            saleRepository.batchInsertTickets(id, ticketIds);
            return id;
        });

        int epoch = inventoryRebuilder.rebuild(saleId);
        return new CreateSaleResult(saleId, name, totalTickets, epoch, SaleStatus.OPEN);
    }

    public RebuildResult rebuild(long saleId) {
        saleRepository.findById(saleId)
                .orElseThrow(() -> new NotFoundException("Sale not found: " + saleId));
        int newEpoch = inventoryRebuilder.rebuild(saleId);
        return new RebuildResult(saleId, newEpoch, SaleStatus.OPEN);
    }

    public SaleStats getStats(long saleId) {
        SaleRecord sale = saleRepository.findById(saleId)
                .orElseThrow(() -> new NotFoundException("Sale not found: " + saleId));
        long totalTickets = saleRepository.countTickets(saleId);
        OrderCounts counts = orderRepository.countStatsBySale(saleId);
        long available = redisInventory.availableCount(saleId, sale.epoch());
        return new SaleStats(
                sale.id(),
                sale.name(),
                sale.status(),
                sale.epoch(),
                totalTickets,
                counts.soldCount(),
                counts.heldCount(),
                available
        );
    }

    public InvariantsSummary getInvariants(long saleId) {
        SaleRecord sale = saleRepository.findById(saleId)
                .orElseThrow(() -> new NotFoundException("Sale not found: " + saleId));
        long totalTickets = saleRepository.countTickets(saleId);
        InvariantCounts counts = redisInventory.invariantCheck(saleId, sale.epoch());

        List<OrderRecord> activeOrders = orderRepository.findActiveBySale(saleId);
        Map<Object, Object> holds = redisInventory.getHoldsEntries(saleId, sale.epoch());

        long missingInRedis = 0;
        for (OrderRecord order : activeOrders) {
            Object heldOrderId = holds.get(order.ticketId());
            if (!order.id().toString().equals(heldOrderId)) {
                missingInRedis++;
            }
        }

        boolean inv1 = counts.overlapCount() == 0
                && (counts.availableCount() + counts.holdsCount() == totalTickets);
        boolean inv2 = missingInRedis == 0;

        return new InvariantsSummary(
                sale.id(),
                sale.epoch(),
                sale.status(),
                totalTickets,
                counts.availableCount(),
                counts.holdsCount(),
                counts.overlapCount(),
                activeOrders.size(),
                missingInRedis,
                inv1,
                inv2,
                inv1 && inv2
        );
    }
}
