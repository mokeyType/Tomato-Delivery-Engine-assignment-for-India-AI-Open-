package org.example.tomato.support;

import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderDtos;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderService;
import org.example.tomato.tracking.TrackingDtos;
import org.example.tomato.tracking.TrackingService;
import org.example.tomato.user.UserRole;
import org.springframework.stereotype.Service;

import java.time.Instant;

/**
 * Authorized read-only tools invoked by AI support.
 * Ownership is ALWAYS enforced inside each tool method, never delegated to the prompt.
 */
@Service
@RequiredArgsConstructor
public class SupportTools {

    private final OrderService orderService;
    private final OrderRepository orderRepository;
    private final TrackingService trackingService;
    private final DelayClassifierService delayClassifierService;

    public OrderDtos.OrderResponse getOrderStatus(AuthenticatedUser actor, Long orderId) {
        return orderService.getOrder(actor, orderId);
    }

    public TrackingDtos.TrackingEvent getTrackingSnapshot(AuthenticatedUser actor, Long orderId) {
        return trackingService.getAuthorizedSnapshot(actor, orderId);
    }

    public SupportDtos.DelayClassification getDelayReason(AuthenticatedUser actor, Long orderId) {
        // Re-verify authorization through OrderService before classifying
        orderService.getOrder(actor, orderId);
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
        return delayClassifierService.classify(order, Instant.now());
    }

    public void requireAdmin(AuthenticatedUser actor) {
        if (!actor.hasRole(UserRole.ADMIN)) {
            throw ApiException.forbidden("FORBIDDEN", "Admin access required.");
        }
    }
}
