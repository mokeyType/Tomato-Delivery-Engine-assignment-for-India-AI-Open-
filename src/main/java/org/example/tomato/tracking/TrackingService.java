package org.example.tomato.tracking;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.util.GeoMath;
import org.example.tomato.dispatch.Assignment;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.dispatch.AssignmentStatus;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.user.UserRole;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class TrackingService {

    private final OrderRepository orderRepository;
    private final AssignmentRepository assignmentRepository;
    private final RiderLocationService riderLocationService;
    private final TransactionTemplate transactionTemplate;
    private final TomatoProperties properties;

    public TrackingDtos.TrackingEvent getAuthorizedSnapshot(AuthenticatedUser actor, Long orderId) {
        OrderSnapshot orderSnap = transactionTemplate.execute(status -> {
            Order order = orderRepository.findById(orderId)
                    .orElseThrow(() -> ApiException.notFound("ORDER_NOT_FOUND", "Order not found."));
            Long assignedRiderId = assignmentRepository
                    .findByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)
                    .map(Assignment::getRiderId)
                    .orElse(null);

            enforceTrackingAccess(actor, order, assignedRiderId);
            return new OrderSnapshot(order, assignedRiderId);
        });
        // Fetch Redis location strictly outside any DB transaction
        return buildEvent("SNAPSHOT", orderSnap.order(), orderSnap.assignedRiderId());
    }

    public TrackingDtos.TrackingEvent buildSnapshotForEvent(String eventType, Long orderId) {
        OrderSnapshot orderSnap = transactionTemplate.execute(status -> {
            Order order = orderRepository.findById(orderId).orElse(null);
            if (order == null) {
                return null;
            }
            Long assignedRiderId = assignmentRepository
                    .findByOrderIdAndStatus(orderId, AssignmentStatus.ACTIVE)
                    .map(Assignment::getRiderId)
                    .orElse(null);
            return new OrderSnapshot(order, assignedRiderId);
        });
        if (orderSnap == null) {
            return null;
        }
        return buildEvent(eventType, orderSnap.order(), orderSnap.assignedRiderId());
    }

    private TrackingDtos.TrackingEvent buildEvent(String eventType, Order order, Long assignedRiderId) {
        LatLng riderLocation = null;
        Long etaSeconds = null;

        if (!order.getStatus().isTerminal() && assignedRiderId != null) {
            Optional<RiderLocationService.RiderSnapshot> locOpt =
                    riderLocationService.getRiderLocationIfOnline(assignedRiderId);
            if (locOpt.isPresent()) {
                riderLocation = locOpt.get().location();
                etaSeconds = computeEtaSeconds(order, riderLocation);
            }
        }

        return new TrackingDtos.TrackingEvent(
                eventType,
                order.getId(),
                order.getStatus(),
                order.getDispatchState(),
                assignedRiderId,
                riderLocation,
                etaSeconds,
                Instant.now()
        );
    }

    /**
     * ETA model per SRS/System Design:
     * - Before pickup: rider -> restaurant -> customer
     * - After pickup: rider -> customer
     * - Returns null if rider location is missing/stale or order is terminal.
     */
    public Long computeEtaSeconds(Order order, LatLng riderLocation) {
        if (riderLocation == null || order.getStatus().isTerminal()) {
            return null;
        }
        double rLat = riderLocation.lat().doubleValue();
        double rLng = riderLocation.lng().doubleValue();
        double pLat = order.getPickupLatitude().doubleValue();
        double pLng = order.getPickupLongitude().doubleValue();
        double dLat = order.getDeliveryLatitude().doubleValue();
        double dLng = order.getDeliveryLongitude().doubleValue();

        double totalKm;
        if (order.getStatus() == OrderStatus.PICKED_UP) {
            totalKm = GeoMath.haversineKm(rLat, rLng, dLat, dLng);
        } else {
            totalKm = GeoMath.haversineKm(rLat, rLng, pLat, pLng)
                    + GeoMath.haversineKm(pLat, pLng, dLat, dLng);
        }
        return GeoMath.estimateEtaSeconds(
                totalKm,
                properties.getTracking().getRoadDistanceFactor(),
                properties.getTracking().getAvgSpeedKmh()
        );
    }

    private void enforceTrackingAccess(AuthenticatedUser actor, Order order, Long assignedRiderId) {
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
        throw ApiException.forbidden("FORBIDDEN", "Not authorized to track this order.");
    }

    private record OrderSnapshot(Order order, Long assignedRiderId) {
    }
}
