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
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.rider.RiderLocationService;
import org.example.tomato.user.UserRole;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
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
        String notice = null;
        Double searchRadiusKm = null;
        Long autoRefundInSeconds = null;
        Instant now = Instant.now();

        if (!order.getStatus().isTerminal() && assignedRiderId != null) {
            Optional<RiderLocationService.RiderSnapshot> locOpt =
                    riderLocationService.getRiderLocationIfOnline(assignedRiderId);
            if (locOpt.isPresent()) {
                riderLocation = locOpt.get().location();
                etaSeconds = computeEtaSeconds(order, riderLocation);
            }
        } else if (order.getStatus() == OrderStatus.READY
                && order.getDispatchState() == DispatchState.WAITING
                && order.getReadyAt() != null) {
            long waitSec = Math.max(0L, Duration.between(order.getReadyAt(), now).getSeconds());
            if (waitSec >= 20) {
                long cancelSec = properties.getDispatch().getNoRiderCancelSeconds();
                double maxRadius = Math.max(properties.getSurge().getMaxRadiusKm(), 10.0);
                long remaining = Math.max(0L, cancelSec - waitSec);
                searchRadiusKm = maxRadius;
                autoRefundInSeconds = remaining;
                notice = formatSearchingNotice(maxRadius, remaining);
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
                now,
                notice,
                searchRadiusKm,
                autoRefundInSeconds
        );
    }

    public static String formatSearchingNotice(double radiusKm, long remainingSeconds) {
        String radiusTxt = (radiusKm == Math.rint(radiusKm))
                ? String.valueOf((long) radiusKm)
                : String.format("%.1f", radiusKm);
        return "Searching up to " + radiusTxt + " km — no rider available yet, it may take extra time (auto-refund in "
                + remainingSeconds + "s if still unassigned).";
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
