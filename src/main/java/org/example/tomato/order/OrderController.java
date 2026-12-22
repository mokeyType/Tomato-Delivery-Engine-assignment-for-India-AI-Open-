package org.example.tomato.order;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.SecurityUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Tag(name = "Orders")
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    @Operation(summary = "Create an order idempotently (requires Idempotency-Key header)")
    public ResponseEntity<OrderDtos.OrderResponse> createOrder(
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody OrderDtos.CreateOrderRequest request) {
        OrderDtos.OrderResponse response = orderService.createOrder(SecurityUtils.currentUser(), idempotencyKey, request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Read an authorized order")
    public ResponseEntity<OrderDtos.OrderResponse> getOrder(@PathVariable Long id) {
        return ResponseEntity.ok(orderService.getOrder(SecurityUtils.currentUser(), id));
    }

    @PostMapping("/{id}/status")
    @Operation(summary = "Transition order status according to role and state machine rules")
    public ResponseEntity<OrderDtos.OrderResponse> updateStatus(
            @PathVariable Long id,
            @Valid @RequestBody OrderDtos.UpdateOrderStatusRequest request) {
        return ResponseEntity.ok(orderService.updateStatus(SecurityUtils.currentUser(), id, request));
    }
}
