package com.flashsale.api.controller;

import com.flashsale.api.service.ReservationService;
import com.flashsale.api.service.ReservationService.ReservationOutcome;
import com.flashsale.api.service.ReservationService.ReservationResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/sales")
public class ReservationController {

    private final ReservationService reservationService;

    public ReservationController(ReservationService reservationService) {
        this.reservationService = reservationService;
    }

    @PostMapping("/{saleId}/reservations")
    public ResponseEntity<ReservationResponse> reserve(
            @PathVariable long saleId,
            @RequestHeader("X-User-Id") long userId) {
        ReservationOutcome outcome = reservationService.reserve(saleId, userId);
        if (outcome.confirming()) {
            return ResponseEntity.status(HttpStatus.ACCEPTED).body(outcome.body());
        }
        return ResponseEntity.ok(outcome.body());
    }
}
