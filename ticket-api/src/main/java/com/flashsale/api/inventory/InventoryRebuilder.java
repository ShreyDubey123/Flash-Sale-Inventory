package com.flashsale.api.inventory;

import com.flashsale.api.guard.SoldOutFlag;
import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OrderRepository.OrderRecord;
import com.flashsale.api.persistence.SaleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Epoch-based inventory rebuild serialized by PostgreSQL exclusive advisory lock.
 * Used both for initial sale activation (DRAFT -> OPEN) and failover/drift recovery.
 */
@Service
public class InventoryRebuilder {

    private static final Logger log = LoggerFactory.getLogger(InventoryRebuilder.class);

    private final SaleRepository saleRepository;
    private final OrderRepository orderRepository;
    private final RedisInventory redisInventory;
    private final EpochCache epochCache;
    private final SoldOutFlag soldOutFlag;
    private final TransactionTemplate transactionTemplate;

    public InventoryRebuilder(
            SaleRepository saleRepository,
            OrderRepository orderRepository,
            RedisInventory redisInventory,
            EpochCache epochCache,
            SoldOutFlag soldOutFlag,
            TransactionTemplate transactionTemplate) {
        this.saleRepository = saleRepository;
        this.orderRepository = orderRepository;
        this.redisInventory = redisInventory;
        this.epochCache = epochCache;
        this.soldOutFlag = soldOutFlag;
        this.transactionTemplate = transactionTemplate;
    }

    public int rebuild(long saleId) {
        Integer builtEpoch = transactionTemplate.execute(status -> {
            saleRepository.acquireAdvisoryLockExclusive(saleId);
            int epoch = saleRepository.pauseAndIncrementEpoch(saleId);

            List<String> allTickets = saleRepository.findTicketIdsBySale(saleId);
            List<OrderRecord> activeOrders = orderRepository.findActiveBySale(saleId);

            Set<String> activeTicketIds = new HashSet<>(activeOrders.size() * 2);
            Map<String, String> holds = new HashMap<>(activeOrders.size() * 2);
            Map<String, String> buyers = new HashMap<>(activeOrders.size() * 2);

            for (OrderRecord order : activeOrders) {
                activeTicketIds.add(order.ticketId());
                holds.put(order.ticketId(), order.id().toString());
                buyers.put(String.valueOf(order.userId()), order.id().toString());
            }

            List<String> available = new ArrayList<>(Math.max(0, allTickets.size() - activeTicketIds.size()));
            for (String ticketId : allTickets) {
                if (!activeTicketIds.contains(ticketId)) {
                    available.add(ticketId);
                }
            }

            redisInventory.populateEpoch(saleId, epoch, available, holds, buyers);
            saleRepository.openSale(saleId);

            log.info("Rebuilt Redis inventory for saleId={} epoch={} available={} held={}",
                    saleId, epoch, available.size(), holds.size());
            return epoch;
        });

        int newEpoch = builtEpoch != null ? builtEpoch : epochCache.refresh(saleId);
        epochCache.refresh(saleId);

        soldOutFlag.clear(saleId);
        if (newEpoch > 1) {
            try {
                redisInventory.deleteEpochKeys(saleId, newEpoch - 1);
            } catch (Exception e) {
                log.debug("Deferred cleanup of old epoch {} for sale {}: {}", newEpoch - 1, saleId, e.getMessage());
            }
        }
        return newEpoch;
    }
}
