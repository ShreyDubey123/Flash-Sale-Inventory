package com.flashsale.worker.notify;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
public class NotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(NotificationConsumer.class);

    @KafkaListener(
            topics = {
                    "${flashsale.topics.order-paid:order-paid}",
                    "${flashsale.topics.order-expired:order-expired}",
                    "${flashsale.topics.refund-requested:refund-requested}"
            },
            groupId = "${spring.kafka.consumer.group-id:sale-worker}-notify"
    )
    public void onOrderEvent(
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            String payload) {
        log.info("Notification event received on topic={}: {}", topic, payload);
    }
}
