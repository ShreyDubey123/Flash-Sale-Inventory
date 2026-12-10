package com.flashsale.common.redis;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RedisKeysTest {

    @Test
    void keysShareSaleHashTagAndIncludeEpoch() {
        long saleId = 42L;
        int epoch = 3;

        assertThat(RedisKeys.epochKey(saleId)).isEqualTo("sale:{sale:42}:epoch");
        assertThat(RedisKeys.availableKey(saleId, epoch)).isEqualTo("sale:{sale:42}:e3:available");
        assertThat(RedisKeys.holdsKey(saleId, epoch)).isEqualTo("sale:{sale:42}:e3:holds");
        assertThat(RedisKeys.buyersKey(saleId, epoch)).isEqualTo("sale:{sale:42}:e3:buyers");
        assertThat(RedisKeys.rateLimitKey(99L)).isEqualTo("rl:{99}");

        assertThat(RedisKeys.availableKey(saleId, 1))
                .isNotEqualTo(RedisKeys.availableKey(saleId, 2));
    }
}
