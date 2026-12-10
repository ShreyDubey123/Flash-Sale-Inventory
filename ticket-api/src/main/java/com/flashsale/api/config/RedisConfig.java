package com.flashsale.api.config;

import com.flashsale.api.inventory.RedisFailoverDetector;
import io.lettuce.core.event.Event;
import io.lettuce.core.event.connection.ConnectedEvent;
import io.lettuce.core.event.connection.ConnectionActivatedEvent;
import io.lettuce.core.event.connection.DisconnectedEvent;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

@Configuration
public class RedisConfig {

    @Bean(destroyMethod = "shutdown")
    public ClientResources lettuceClientResources(ObjectProvider<RedisFailoverDetector> detectorProvider) {
        DefaultClientResources resources = DefaultClientResources.create();
        resources.eventBus().get().subscribe(event -> notifyDetector(event, detectorProvider));
        return resources;
    }

    private void notifyDetector(Event event, ObjectProvider<RedisFailoverDetector> detectorProvider) {
        RedisFailoverDetector detector = detectorProvider.getIfAvailable();
        if (detector == null) {
            return;
        }
        if (event instanceof DisconnectedEvent) {
            detector.onDisconnected();
        } else if (event instanceof ConnectionActivatedEvent || event instanceof ConnectedEvent) {
            detector.onReconnected();
        }
    }

    @Bean
    public LettuceClientConfigurationBuilderCustomizer lettuceClientCustomizer(ClientResources clientResources) {
        return builder -> builder.clientResources(clientResources);
    }

    @Bean
    public StringRedisTemplate stringRedisTemplate(RedisConnectionFactory connectionFactory) {
        return new StringRedisTemplate(connectionFactory);
    }
}
