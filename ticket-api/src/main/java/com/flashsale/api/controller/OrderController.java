package com.flashsale.api.controller;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.flashsale.api.error.GlobalExceptionHandler.NotFoundException;
import com.flashsale.api.persistence.OrderRepository;
import com.flashsale.api.persistence.OrderRepository.OrderRecord;
import com.flashsale.common.id.Ids;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderRepository orderRepository;
    private final Duration graceWindow;

    public OrderController(
            OrderRepository orderRepository,
            @Value("${flashsale.grace-window-seconds:10}") long graceWindowSeconds) {
        this.orderRepository = orderRepository;
        this.graceWindow = Duration.ofSeconds(graceWindowSeconds);
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record OrderStatusResponse(
            UUID orderId,
            Long saleId,
            String ticketId,
            Long userId,
            Integer epoch,
            String status,
            Instant expiresAt,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static OrderStatusResponse from(OrderRecord r) {
            return new OrderStatusResponse(
                    r.id(), r.saleId(), r.ticketId(), r.userId(),
                    r.epoch(), r.status().name(), r.expiresAt(), r.createdAt(), r.updatedAt());
        }

        public static OrderStatusResponse confirming(UUID orderId) {
            return new OrderStatusResponse(orderId, null, null, null, null, "CONFIRMING", null, null, null);
        }
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<OrderStatusResponse> getOrder(@PathVariable UUID orderId) {
        Optional<OrderRecord> found = orderRepository.findById(orderId);
        if (found.isPresent()) {
            return ResponseEntity.ok(OrderStatusResponse.from(found.get()));
        }
        if (orderId.version() == 7 && !Ids.isOlderThan(orderId, graceWindow, Instant.now())) {
            return ResponseEntity.ok(OrderStatusResponse.confirming(orderId));
        }
        throw new NotFoundException("Order not found: " + orderId);
    }
}
