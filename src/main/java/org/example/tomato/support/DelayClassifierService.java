package org.example.tomato.support;

import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.dispatch.Assignment;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.dispatch.AssignmentStatus;
import org.example.tomato.dispatch.Offer;
import org.example.tomato.dispatch.OfferRepository;
import org.example.tomato.dispatch.OfferStatus;
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.Order;
import org.example.tomato.order.OrderStatus;
import org.example.tomato.payment.Payment;
import org.example.tomato.payment.PaymentRepository;
import org.example.tomato.payment.PaymentStatus;
import org.example.tomato.rider.RiderLocationService;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Shared evidence-based delay classifier for both AI support tools and admin GET /api/ops/delays.
 * Never fabricates causes (e.g. traffic) without observed evidence.
 */
@Service
@RequiredArgsConstructor
public class DelayClassifierService {

    private final PaymentRepository paymentRepository;
    private final OfferRepository offerRepository;
    private final AssignmentRepository assignmentRepository;
    private final RiderLocationService riderLocationService;
    private final TomatoProperties properties;

    public SupportDtos.DelayClassification classify(Order order, Instant now) {
        Map<String, Object> evidence = new LinkedHashMap<>();
        evidence.put("status", order.getStatus().name());
        evidence.put("dispatch_state", order.getDispatchState().name());

        if (order.getStatus().isTerminal()) {
            return new SupportDtos.DelayClassification(
                    order.getId(), order.getStatus(), DelayReason.UNKNOWN, false, evidence, now);
        }

        // 1. PAYMENT_PENDING
        PaymentStatus paymentStatus = paymentRepository.findByOrderId(order.getId())
                .map(Payment::getStatus)
                .orElse(PaymentStatus.PENDING);
        evidence.put("payment_status", paymentStatus.name());
        if (order.getStatus() == OrderStatus.PLACED && paymentStatus != PaymentStatus.SUCCEEDED) {
            long ageSec = elapsedSeconds(order.getCreatedAt(), now);
            evidence.put("waiting_seconds", ageSec);
            boolean delayed = ageSec >= properties.getDelay().getPaymentPendingSeconds();
            return new SupportDtos.DelayClassification(
                    order.getId(), order.getStatus(), DelayReason.PAYMENT_PENDING, delayed, evidence, now);
        }

        // 2. RESTAURANT_DELAY (placed+paid waiting to accept, or accepted waiting for READY)
        if (order.getStatus() == OrderStatus.PLACED && paymentStatus == PaymentStatus.SUCCEEDED) {
            long ageSec = elapsedSeconds(order.getCreatedAt(), now);
            evidence.put("waiting_for_accept_seconds", ageSec);
            evidence.put("threshold_seconds", properties.getDelay().getRestaurantAcceptSeconds());
            boolean delayed = ageSec >= properties.getDelay().getRestaurantAcceptSeconds();
            return new SupportDtos.DelayClassification(
                    order.getId(), order.getStatus(),
                    delayed ? DelayReason.RESTAURANT_DELAY : DelayReason.UNKNOWN,
                    delayed, evidence, now);
        }
        if (order.getStatus() == OrderStatus.ACCEPTED) {
            long prepSec = elapsedSeconds(order.getAcceptedAt() != null ? order.getAcceptedAt() : order.getCreatedAt(), now);
            evidence.put("prep_seconds", prepSec);
            evidence.put("threshold_seconds", properties.getDelay().getRestaurantPrepSeconds());
            boolean delayed = prepSec >= properties.getDelay().getRestaurantPrepSeconds();
            return new SupportDtos.DelayClassification(
                    order.getId(), order.getStatus(),
                    delayed ? DelayReason.RESTAURANT_DELAY : DelayReason.UNKNOWN,
                    delayed, evidence, now);
        }

        // 3. READY order waiting for dispatch or offered
        Optional<Assignment> activeAssignment = assignmentRepository
                .findByOrderIdAndStatus(order.getId(), AssignmentStatus.ACTIVE);
        if (activeAssignment.isPresent()) {
            Long riderId = activeAssignment.get().getRiderId();
            boolean online = riderLocationService.isOnline(riderId);
            evidence.put("assigned_rider_id", riderId);
            evidence.put("rider_online", online);

            if (!online) {
                return new SupportDtos.DelayClassification(
                        order.getId(), order.getStatus(), DelayReason.RIDER_OFFLINE, true, evidence, now);
            }
            if (order.getStatus() == OrderStatus.PICKED_UP) {
                long transitSec = elapsedSeconds(
                        order.getPickedUpAt() != null ? order.getPickedUpAt() : activeAssignment.get().getAssignedAt(), now);
                evidence.put("transit_seconds", transitSec);
                evidence.put("threshold_seconds", properties.getDelay().getDeliverySeconds());
                boolean delayed = transitSec >= properties.getDelay().getDeliverySeconds();
                return new SupportDtos.DelayClassification(
                        order.getId(), order.getStatus(),
                        delayed ? DelayReason.DELIVERY_DELAY : DelayReason.UNKNOWN,
                        delayed, evidence, now);
            }
            return new SupportDtos.DelayClassification(
                    order.getId(), order.getStatus(), DelayReason.UNKNOWN, false, evidence, now);
        }

        if (order.getStatus() == OrderStatus.READY) {
            List<Offer> offers = offerRepository.findByOrderIdOrderByCreatedAtDesc(order.getId());
            long expiredCount = offers.stream().filter(o -> o.getStatus() == OfferStatus.EXPIRED).count();
            long offlineCancelled = offers.stream()
                    .filter(o -> o.getStatus() == OfferStatus.CANCELLED && "RIDER_OFFLINE".equals(o.getResolutionReason()))
                    .count();
            evidence.put("total_offers", offers.size());
            evidence.put("expired_offers", expiredCount);
            evidence.put("offline_cancelled_offers", offlineCancelled);
            evidence.put("waiting_for_rider_seconds", elapsedSeconds(order.getReadyAt(), now));

            if (offlineCancelled > 0) {
                return new SupportDtos.DelayClassification(
                        order.getId(), order.getStatus(), DelayReason.RIDER_OFFLINE, true, evidence, now);
            }
            if (expiredCount > 0) {
                return new SupportDtos.DelayClassification(
                        order.getId(), order.getStatus(), DelayReason.OFFER_TIMEOUT, true, evidence, now);
            }
            if (order.getDispatchState() == DispatchState.WAITING) {
                return new SupportDtos.DelayClassification(
                        order.getId(), order.getStatus(), DelayReason.NO_RIDER_AVAILABLE, true, evidence, now);
            }
        }

        return new SupportDtos.DelayClassification(
                order.getId(), order.getStatus(), DelayReason.UNKNOWN, false, evidence, now);
    }

    private long elapsedSeconds(Instant since, Instant now) {
        if (since == null || now == null) {
            return 0L;
        }
        return Math.max(0L, Duration.between(since, now).getSeconds());
    }
}
