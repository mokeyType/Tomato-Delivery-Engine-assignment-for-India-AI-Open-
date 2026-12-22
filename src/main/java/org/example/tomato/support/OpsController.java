package org.example.tomato.support;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.SecurityUtils;
import org.example.tomato.dispatch.SurgeEvaluator;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;

@RestController
@RequestMapping("/api/ops")
@RequiredArgsConstructor
@Tag(name = "Ops")
public class OpsController {

    private static final List<OrderStatus> ACTIVE_STATUSES = List.of(
            OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY, OrderStatus.PICKED_UP
    );

    private final SupportTools supportTools;
    private final OrderRepository orderRepository;
    private final DelayClassifierService delayClassifierService;
    private final SurgeEvaluator surgeEvaluator;

    @GetMapping("/surge")
    @Operation(summary = "Admin-only live surge status (waiting demand vs online rider supply)")
    public ResponseEntity<SurgeEvaluator.SurgeSnapshot> getSurgeStatus() {
        supportTools.requireAdmin(SecurityUtils.currentUser());
        return ResponseEntity.ok(surgeEvaluator.evaluateCurrent());
    }

    @GetMapping("/delays")
    @Operation(summary = "Admin-only paginated delay classification view using the shared delay classifier")
    public ResponseEntity<SupportDtos.OpsDelaysPageResponse> listDelays(
            @RequestParam(required = false) DelayReason reason,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        supportTools.requireAdmin(SecurityUtils.currentUser());

        int safePage = Math.max(0, page);
        int safeSize = Math.min(100, Math.max(1, size));
        Instant now = Instant.now();

        Page<Order> orderPage = orderRepository.findByStatusInOrderByCreatedAtAsc(
                ACTIVE_STATUSES, PageRequest.of(safePage, safeSize));

        List<SupportDtos.DelayClassification> items = orderPage.getContent().stream()
                .map(order -> delayClassifierService.classify(order, now))
                .filter(c -> reason == null || c.reason() == reason)
                .toList();

        return ResponseEntity.ok(new SupportDtos.OpsDelaysPageResponse(
                items,
                orderPage.getNumber(),
                orderPage.getSize(),
                orderPage.getTotalElements(),
                orderPage.getTotalPages()
        ));
    }
}
