package com.flashsale.api.controller;

import com.flashsale.api.service.SaleAdminService;
import com.flashsale.api.service.SaleAdminService.CreateSaleResult;
import com.flashsale.api.service.SaleAdminService.InvariantsSummary;
import com.flashsale.api.service.SaleAdminService.RebuildResult;
import com.flashsale.api.service.SaleAdminService.SaleStats;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/admin/sales")
public class AdminController {

    private final SaleAdminService saleAdminService;

    public AdminController(SaleAdminService saleAdminService) {
        this.saleAdminService = saleAdminService;
    }

    public record CreateSaleRequest(
            @NotBlank String name,
            @Min(1) int totalTickets,
            Integer holdSeconds
    ) {
    }

    @PostMapping
    public ResponseEntity<CreateSaleResult> createSale(@Valid @RequestBody CreateSaleRequest request) {
        CreateSaleResult result = saleAdminService.createSale(
                request.name(), request.totalTickets(), request.holdSeconds());
        return ResponseEntity.status(HttpStatus.CREATED).body(result);
    }

    @PostMapping("/{id}/rebuild")
    public ResponseEntity<RebuildResult> rebuild(@PathVariable long id) {
        return ResponseEntity.ok(saleAdminService.rebuild(id));
    }

    @GetMapping("/{id}/invariants")
    public ResponseEntity<InvariantsSummary> invariants(@PathVariable long id) {
        return ResponseEntity.ok(saleAdminService.getInvariants(id));
    }

    @GetMapping("/{id}/stats")
    public ResponseEntity<SaleStats> stats(@PathVariable long id) {
        return ResponseEntity.ok(saleAdminService.getStats(id));
    }
}
