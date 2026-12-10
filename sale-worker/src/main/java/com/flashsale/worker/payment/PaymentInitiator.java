package com.flashsale.worker.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.common.event.TicketReservedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentInitiator {

    private static final Logger log = LoggerFactory.getLogger(PaymentInitiator.class);

    private final ObjectMapper objectMapper;
    private final MockPaymentGateway mockPaymentGateway;
    private final PaymentStateMachine paymentStateMachine;

    public PaymentInitiator(
            ObjectMapper objectMapper,
            MockPaymentGateway mockPaymentGateway,
            PaymentStateMachine paymentStateMachine) {
        this.objectMapper = objectMapper;
        this.mockPaymentGateway = mockPaymentGateway;
        this.paymentStateMachine = paymentStateMachine;
    }

    @KafkaListener(
            topics = "${flashsale.topics.ticket-reserved:ticket-reserved}",
            groupId = "${spring.kafka.consumer.group-id:sale-worker}"
    )
    public void onTicketReserved(String message) {
        try {
            TicketReservedEvent event = objectMapper.readValue(message, TicketReservedEvent.class);
            mockPaymentGateway.initiate(event.orderId());
            paymentStateMachine.markPaymentPending(event.orderId());
        } catch (Exception e) {
            log.error("Failed to process TicketReserved message: {}", message, e);
        }
    }
}
