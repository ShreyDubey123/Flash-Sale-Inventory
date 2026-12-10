package com.flashsale.chaos;

import com.flashsale.api.inventory.RedisInventory;
import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.common.redis.LuaScripts;
import com.flashsale.common.redis.LuaScripts.InvariantCounts;
import com.flashsale.common.redis.RedisKeys;
import com.flashsale.worker.expiry.ExpirySweeper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class StaleReleaseFencingTest extends AbstractChaosTest {

    @Autowired
    private SaleAdminService saleAdminService;

    @Autowired
    private ReservationService reservationService;

    @Autowired
    private ExpirySweeper expirySweeper;

    @Autowired
    private LuaScripts luaScripts;

    @Autowired
    private RedisInventory redisInventory;

    @Test
    void staleReleaseWithOldOrderIdIsNoOpAfterTicketIsResold() {
        CreateSaleResult sale = saleAdminService.createSale("Fencing-Sale", 1, 1);
        long saleId = sale.saleId();
        int epoch = sale.epoch();

        // User 1 reserves the single ticket
        var first = reservationService.reserve(saleId, 101L).body();
        UUID oldOrderId = first.orderId();
        String ticketId = first.ticketId();

        // Force expiry of first order and sweep it so the ticket returns to available
        jdbc.update("UPDATE orders SET expires_at = now() - interval '5 seconds' WHERE id = :id",
                Map.of("id", oldOrderId));
        int swept = expirySweeper.sweepSale(saleId);
        assertThat(swept).isEqualTo(1);

        // User 2 reserves the same ticket with a new orderId
        var second = reservationService.reserve(saleId, 202L).body();
        UUID newOrderId = second.orderId();
        assertThat(second.ticketId()).isEqualTo(ticketId);
        assertThat(newOrderId).isNotEqualTo(oldOrderId);

        // A delayed/stale sweeper attempts to release using oldOrderId
        luaScripts.evalshaRelease(saleId, epoch, ticketId, 101L, oldOrderId);
        luaScripts.evalshaRelease(saleId, epoch, ticketId, 202L, oldOrderId);

        // New owner's hold and buyer mapping must remain untouched; ticket must NOT be in available
        Object currentHold = redisTemplate.opsForHash().get(RedisKeys.holdsKey(saleId, epoch), ticketId);
        Object currentBuyer = redisTemplate.opsForHash().get(RedisKeys.buyersKey(saleId, epoch), "202");
        assertThat(currentHold).isEqualTo(newOrderId.toString());
        assertThat(currentBuyer).isEqualTo(newOrderId.toString());
        assertThat(redisTemplate.opsForSet().isMember(RedisKeys.availableKey(saleId, epoch), ticketId)).isFalse();

        InvariantCounts counts = redisInventory.invariantCheck(saleId, epoch);
        assertThat(counts.availableCount()).isZero();
        assertThat(counts.holdsCount()).isEqualTo(1);
        assertThat(counts.overlapCount()).isZero();
    }
}
