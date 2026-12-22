package org.example.tomato.order;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.tx.TransactionRetryExecutor;
import org.example.tomato.common.util.HashingUtil;
import org.example.tomato.dispatch.Assignment;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.dispatch.AssignmentStatus;
import org.example.tomato.dispatch.Offer;
import org.example.tomato.dispatch.OfferRepository;
import org.example.tomato.dispatch.OfferStatus;
import org.example.tomato.event.OutboxService;
import org.example.tomato.payment.Payment;
import org.example.tomato.payment.PaymentRepository;
import org.example.tomato.payment.PaymentStatus;
import org.example.tomato.restaurant.Restaurant;
import org.example.tomato.restaurant.RestaurantRepository;
import org.example.tomato.rider.Rider;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.rider.RiderRepository;
import org.example.tomato.user.UserRole;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final RestaurantRepository restaurantRepository;
    private final PaymentRepository paymentRepository;
    private final OfferRepository offerRepository;
    private final AssignmentRepository assignmentRepository;
    private final RiderRepository riderRepository;
    private final RiderLocationService riderLocationService;
    private final OutboxService outboxService;
    private final TransactionTemplate transactionTemplate;
    private final TransactionRetryExecutor retryExecutor;

    public OrderDtos.OrderResponse createOrder(AuthenticatedUser actor,
                                               String rawIdempotencyKey,
                                               OrderDtos.CreateOrderRequest request) {
        if (!actor.hasRole(UserRole.CUSTOMER)) {
            throw ApiException.forbidden("FORBIDDEN", "Only customers can place orders.");
        }
        String idempotencyKey = validateIdempotencyKey(rawIdempotencyKey);
        BigDecimal normalizedTotal = request.total().setScale(2, RoundingMode.HALF_UP);
        BigDecimal delLat = request.deliveryLocation().lat().setScale(6, RoundingMode.HALF_UP);
        BigDecimal delLng = request.deliveryLocation().lng().setScale(6, RoundingMode.HALF_UP);
        String requestHash = canonicalOrderHash(request.restaurantId(), normalizedTotal, delLat, delLng);

        try {
            return transactionTemplate.execute(status -> {
                Restaurant restaurant = restaurantRepository.findById(request.restaurantId())
                        .orElseThrow(() -> ApiException.notFound("RESTAURANT_NOT_FOUND", "Restaurant not found."));

                Order order = new Order();
                order.setCustomerId(actor.userId());
                order.setRestaurantId(restaurant.getId());
                order.setTotal(normalizedTotal);
                order.setStatus(OrderStatus.PLACED);
                order.setDispatchState(DispatchState.NOT_READY);
                order.setDeliveryLatitude(delLat);
                order.setDeliveryLongitude(delLng);
                order.setPickupLatitude(restaurant.getLatitude());
                order.setPickupLongitude(restaurant.getLongitude());
                order.setIdempotencyKey(idempotencyKey);
                order.setRequestHash(requestHash);
                order = orderRepository.saveAndFlush(order);

                Payment payment = paymentRepository.saveAndFlush(new Payment(order.getId(), normalizedTotal));
                return toResponse(order, payment.getStatus(), null);
            });
        } catch (DataIntegrityViolationException dup) {
            // Concurrent duplicate creation hit uk_order_idempotency; rollback completed, fetch winner in fresh tx
            return transactionTemplate.execute(status -> {
                Order existing = orderRepository.findByCustomerIdAndIdempotencyKey(actor.userId(), idempotencyKey)
                        .orElseThrow(() -> dup);
                if (!existing.getRequestHash().equals(requestHash)) {
                    throw ApiException.conflict(
                            "IDEMPOTENCY_CONFLICT",
                            "Idempotency-Key was already used with a different request payload.");
                }
                PaymentStatus paymentStatus = paymentRepository.findByOrderId(existing.getId())
                        .map(Payment::getStatus)
                        .orElse(PaymentStatus.PENDING);
                Long assignedRiderId = assignmentRepository.findByOrderIdAndStatus(existing.getId(), AssignmentStatus.ACTIVE)
                        .map(Assignment::getRiderId)
                        .orElse(null);
                return toResponse(existing, paymentStatus, assignedRiderId);
            });
        }
    }

    public OrderDtos.OrderResponse getOrder(AuthenticatedUser actor, Long orderId) {
        return transactionTemplate.execute(status -> {
            Order order = orderRepository.findById(orderId)
                    .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
            Optional<Assignment> activeAssignment = assignmentRepository
                    .findByOrderIdAndStatus(order.getId(), AssignmentStatus.ACTIVE);
            Long assignedRiderId = activeAssignment.map(Assignment::getRiderId).orElse(null);
            enforceReadAccess(actor, order, assignedRiderId);

            PaymentStatus paymentStatus = paymentRepository.findByOrderId(order.getId())
                    .map(Payment::getStatus)
                    .orElse(PaymentStatus.PENDING);
            return toResponse(order, paymentStatus, assignedRiderId);
        });
    }

    public OrderDtos.OrderResponse updateStatus(AuthenticatedUser actor,
                                                Long orderId,
                                                OrderDtos.UpdateOrderStatusRequest request) {
        OrderStatus target = request.status();
        StatusUpdateOutcome outcome = retryExecutor.execute("order-status-" + target, () -> {
            Order order = orderRepository.findByIdForUpdate(orderId)
                    .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
            Instant now = orderRepository.currentDatabaseTime();
            Payment payment = paymentRepository.findByOrderId(order.getId())
                    .orElseThrow(() -> ApiException.conflict("PAYMENT_NOT_FOUND", "Payment record missing for order."));

            if (order.getStatus().isTerminal()) {
                throw ApiException.conflict("INVALID_TRANSITION",
                        "Order is in terminal state " + order.getStatus() + " and cannot transition to " + target + ".");
            }

            Long riderToRefresh = null;
            Long activeRiderId = null;

            switch (target) {
                case ACCEPTED -> {
                    requireOwningRestaurant(actor, order);
                    if (order.getStatus() != OrderStatus.PLACED) {
                        throw ApiException.conflict("INVALID_TRANSITION",
                                "Cannot transition order from " + order.getStatus() + " to ACCEPTED.");
                    }
                    if (payment.getStatus() != PaymentStatus.SUCCEEDED) {
                        throw ApiException.conflict("PAYMENT_REQUIRED",
                                "Order payment must succeed before restaurant acceptance.");
                    }
                    order.setStatus(OrderStatus.ACCEPTED);
                    order.setAcceptedAt(now);
                    orderRepository.save(order);
                    enqueueStatusEvent(order, "order.status_changed", null);
                }
                case READY -> {
                    requireOwningRestaurant(actor, order);
                    if (order.getStatus() != OrderStatus.ACCEPTED) {
                        throw ApiException.conflict("INVALID_TRANSITION",
                                "Cannot transition order from " + order.getStatus() + " to READY.");
                    }
                    order.setStatus(OrderStatus.READY);
                    order.setDispatchState(DispatchState.WAITING);
                    order.setReadyAt(now);
                    order.setNextDispatchAt(now);
                    orderRepository.save(order);
                    // Queue-driven dispatch happens asynchronously via outbox relay -> Kafka -> DispatchWorker
                    enqueueStatusEvent(order, "order.ready", null);
                }
                case PICKED_UP -> {
                    if (order.getStatus() != OrderStatus.READY) {
                        throw ApiException.conflict("INVALID_TRANSITION",
                                "Cannot transition order from " + order.getStatus() + " to PICKED_UP.");
                    }
                    Assignment assignment = assignmentRepository.findActiveByOrderIdForUpdate(order.getId())
                            .orElseThrow(() -> ApiException.conflict("NO_ACTIVE_ASSIGNMENT",
                                    "Order has no active rider assignment."));
                    if (!actor.hasRole(UserRole.RIDER) || !actor.userId().equals(assignment.getRiderId())) {
                        throw ApiException.forbidden("FORBIDDEN", "Only the assigned rider can pick up this order.");
                    }
                    order.setStatus(OrderStatus.PICKED_UP);
                    order.setPickedUpAt(now);
                    activeRiderId = assignment.getRiderId();
                    orderRepository.save(order);
                    enqueueStatusEvent(order, "order.status_changed", activeRiderId);
                }
                case DELIVERED -> {
                    if (order.getStatus() != OrderStatus.PICKED_UP) {
                        throw ApiException.conflict("INVALID_TRANSITION",
                                "Cannot transition order from " + order.getStatus() + " to DELIVERED.");
                    }
                    // Lock order -> rider -> assignment
                    Assignment assignmentSnapshot = assignmentRepository
                            .findByOrderIdAndStatus(order.getId(), AssignmentStatus.ACTIVE)
                            .orElseThrow(() -> ApiException.conflict("NO_ACTIVE_ASSIGNMENT",
                                    "Order has no active rider assignment."));
                    if (!actor.hasRole(UserRole.RIDER) || !actor.userId().equals(assignmentSnapshot.getRiderId())) {
                        throw ApiException.forbidden("FORBIDDEN", "Only the assigned rider can deliver this order.");
                    }
                    riderRepository.findByIdForUpdate(assignmentSnapshot.getRiderId());
                    Assignment assignment = assignmentRepository.findActiveByOrderIdForUpdate(order.getId())
                            .orElseThrow(() -> ApiException.conflict("NO_ACTIVE_ASSIGNMENT",
                                    "Order has no active rider assignment."));

                    int released = riderRepository.releaseOccupiedSlot(assignment.getRiderId());
                    if (released != 1) {
                        throw ApiException.conflict("CAPACITY_INVARIANT_ERROR",
                                "Failed to release rider occupied capacity.");
                    }
                    assignment.setStatus(AssignmentStatus.COMPLETED);
                    assignment.setEndedAt(now);
                    assignment.setEndReason("DELIVERED");
                    assignmentRepository.save(assignment);

                    order.setStatus(OrderStatus.DELIVERED);
                    order.setDispatchState(DispatchState.CLOSED);
                    order.setDeliveredAt(now);
                    order.setNextDispatchAt(null);
                    orderRepository.save(order);

                    riderToRefresh = assignment.getRiderId();
                    enqueueStatusEvent(order, "order.delivered", riderToRefresh);
                    outboxService.enqueue("RIDER", riderToRefresh, "capacity.available", Map.of(
                            "rider_id", riderToRefresh,
                            "freed_order_id", order.getId(),
                            "reason", "DELIVERED"
                    ));
                }
                case CANCELLED -> {
                    enforceCancelPolicy(actor, order);
                    riderToRefresh = releasePendingOfferOrAssignment(order, now, "ORDER_CANCELLED");

                    order.setStatus(OrderStatus.CANCELLED);
                    order.setDispatchState(DispatchState.CLOSED);
                    order.setCancelledAt(now);
                    order.setNextDispatchAt(null);
                    order.setCancellationReason(request.reason());
                    orderRepository.save(order);

                    enqueueStatusEvent(order, "order.cancelled", riderToRefresh);
                    if (riderToRefresh != null) {
                        outboxService.enqueue("RIDER", riderToRefresh, "capacity.available", Map.of(
                                "rider_id", riderToRefresh,
                                "freed_order_id", order.getId(),
                                "reason", "ORDER_CANCELLED"
                        ));
                    }
                }
                default -> throw ApiException.conflict("INVALID_TRANSITION", "Invalid target status: " + target);
            }

            RiderCacheState cacheState = null;
            if (riderToRefresh != null) {
                Rider rider = riderRepository.findById(riderToRefresh).orElse(null);
                if (rider != null) {
                    cacheState = new RiderCacheState(rider.getId(), rider.getCapacity(),
                            rider.getOccupiedCapacity(), rider.getReservedCapacity());
                }
            }
            return new StatusUpdateOutcome(toResponse(order, payment.getStatus(), activeRiderId), cacheState);
        });

        // Refresh advisory Redis cache strictly after commit
        if (outcome.cacheState() != null) {
            RiderCacheState cs = outcome.cacheState();
            riderLocationService.updateAvailabilityCache(cs.riderId(), cs.capacity(), cs.occupied(), cs.reserved());
        }
        return outcome.response();
    }

    /**
     * Releases any single pending offer reservation OR active pre-pickup assignment under order lock.
     * Follows strict lock ordering: order -> offer -> rider -> assignment.
     */
    private Long releasePendingOfferOrAssignment(Order order, Instant now, String reason) {
        Optional<Offer> pendingOfferOpt = offerRepository.findPendingByOrderIdForUpdate(order.getId());
        if (pendingOfferOpt.isPresent()) {
            Offer offer = pendingOfferOpt.get();
            riderRepository.findByIdForUpdate(offer.getRiderId());
            int released = riderRepository.releaseReservedSlot(offer.getRiderId());
            if (released != 1) {
                throw ApiException.conflict("CAPACITY_INVARIANT_ERROR", "Failed to release rider reserved capacity.");
            }
            offer.setStatus(OfferStatus.CANCELLED);
            offer.setResolvedAt(now);
            offer.setResolutionReason(reason);
            offerRepository.save(offer);
            return offer.getRiderId();
        }

        Optional<Assignment> activeSnapshot = assignmentRepository.findByOrderIdAndStatus(order.getId(), AssignmentStatus.ACTIVE);
        if (activeSnapshot.isPresent()) {
            Long riderId = activeSnapshot.get().getRiderId();
            riderRepository.findByIdForUpdate(riderId);
            Assignment assignment = assignmentRepository.findActiveByOrderIdForUpdate(order.getId()).orElse(null);
            if (assignment != null) {
                int released = riderRepository.releaseOccupiedSlot(riderId);
                if (released != 1) {
                    throw ApiException.conflict("CAPACITY_INVARIANT_ERROR", "Failed to release rider occupied capacity.");
                }
                assignment.setStatus(AssignmentStatus.REVOKED);
                assignment.setEndedAt(now);
                assignment.setEndReason(reason);
                assignmentRepository.save(assignment);
                return riderId;
            }
        }
        return null;
    }

    private void enqueueStatusEvent(Order order, String eventType, Long riderId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("order_id", order.getId());
        payload.put("status", order.getStatus().name());
        payload.put("dispatch_state", order.getDispatchState().name());
        if (riderId != null) {
            payload.put("rider_id", riderId);
        }
        outboxService.enqueue("ORDER", order.getId(), eventType, payload);
    }

    private void requireOwningRestaurant(AuthenticatedUser actor, Order order) {
        if (!actor.hasRole(UserRole.RESTAURANT) || !actor.userId().equals(order.getRestaurantId())) {
            throw ApiException.forbidden("FORBIDDEN", "Only the owning restaurant can perform this action.");
        }
    }

    private void enforceCancelPolicy(AuthenticatedUser actor, Order order) {
        if (order.getStatus() == OrderStatus.PICKED_UP) {
            throw ApiException.conflict("CANNOT_CANCEL_AFTER_PICKUP",
                    "Orders cannot be cancelled after pickup.");
        }
        if (actor.hasRole(UserRole.ADMIN)) {
            return;
        }
        if (actor.hasRole(UserRole.RESTAURANT) && actor.userId().equals(order.getRestaurantId())) {
            return; // Restaurant may cancel PLACED, ACCEPTED, or READY
        }
        if (actor.hasRole(UserRole.CUSTOMER) && actor.userId().equals(order.getCustomerId())) {
            if (order.getStatus() != OrderStatus.PLACED) {
                throw ApiException.conflict("CANNOT_CANCEL_ORDER",
                        "Customers can only cancel orders in PLACED state.");
            }
            return;
        }
        throw ApiException.forbidden("FORBIDDEN", "Not authorized to cancel this order.");
    }

    private void enforceReadAccess(AuthenticatedUser actor, Order order, Long assignedRiderId) {
        if (actor.hasRole(UserRole.ADMIN)) {
            return;
        }
        if (actor.hasRole(UserRole.CUSTOMER) && actor.userId().equals(order.getCustomerId())) {
            return;
        }
        if (actor.hasRole(UserRole.RESTAURANT) && actor.userId().equals(order.getRestaurantId())) {
            return;
        }
        if (actor.hasRole(UserRole.RIDER) && actor.userId().equals(assignedRiderId)) {
            return;
        }
        throw ApiException.forbidden("FORBIDDEN", "Not authorized to access this order.");
    }

    private String validateIdempotencyKey(String key) {
        if (key == null || key.trim().isEmpty()) {
            throw ApiException.badRequest("MISSING_IDEMPOTENCY_KEY", "Idempotency-Key header is required.");
        }
        String trimmed = key.trim();
        if (trimmed.length() > 128) {
            throw ApiException.badRequest("INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be at most 128 characters.");
        }
        return trimmed;
    }

    public static String canonicalOrderHash(Long restaurantId, BigDecimal total, BigDecimal lat, BigDecimal lng) {
        String canonical = restaurantId + "|"
                + total.setScale(2, RoundingMode.HALF_UP).toPlainString() + "|"
                + lat.setScale(6, RoundingMode.HALF_UP).toPlainString() + "|"
                + lng.setScale(6, RoundingMode.HALF_UP).toPlainString();
        return HashingUtil.sha256Hex(canonical);
    }

    private OrderDtos.OrderResponse toResponse(Order order, PaymentStatus paymentStatus, Long assignedRiderId) {
        return new OrderDtos.OrderResponse(
                order.getId(),
                order.getStatus(),
                order.getTotal(),
                paymentStatus,
                order.getDispatchState(),
                order.getCustomerId(),
                order.getRestaurantId(),
                assignedRiderId,
                new LatLng(order.getPickupLatitude(), order.getPickupLongitude()),
                new LatLng(order.getDeliveryLatitude(), order.getDeliveryLongitude()),
                order.getAcceptedAt(),
                order.getReadyAt(),
                order.getPickedUpAt(),
                order.getDeliveredAt(),
                order.getCancelledAt(),
                order.getCancellationReason(),
                order.getCreatedAt()
        );
    }

    private record RiderCacheState(Long riderId, int capacity, int occupied, int reserved) {
    }

    private record StatusUpdateOutcome(OrderDtos.OrderResponse response, RiderCacheState cacheState) {
    }
}
