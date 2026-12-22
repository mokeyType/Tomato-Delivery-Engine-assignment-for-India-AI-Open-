package org.example.tomato.dispatch;

import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.util.GeoMath;
import org.example.tomato.order.Order;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Bonus: Route-aware batching evaluator (up to 2 compatible orders per rider).
 * Checks pickup detour, drop-off proximity, and total extra route detour before
 * allowing a new order to be batched onto a rider already carrying an active order.
 */
@Component
@RequiredArgsConstructor
public class RouteBatchingEvaluator {

    private final TomatoProperties properties;

    public BatchDecision evaluate(Order candidateOrder,
                                  List<Order> riderActiveOrders,
                                  double riderToNewPickupKm) {
        return evaluate(candidateOrder, riderActiveOrders, riderToNewPickupKm,
                properties.getBatching().getBatchBonusKm());
    }

    public BatchDecision evaluate(Order candidateOrder,
                                  List<Order> riderActiveOrders,
                                  double riderToNewPickupKm,
                                  double batchBonusKm) {
        if (riderActiveOrders == null || riderActiveOrders.isEmpty()) {
            return BatchDecision.eligible(false, null, 0.0, riderToNewPickupKm);
        }

        TomatoProperties.Batching cfg = properties.getBatching();
        if (!cfg.isEnabled()) {
            return BatchDecision.incompatible("BATCHING_DISABLED");
        }
        if (riderActiveOrders.size() >= cfg.getMaxBatchSize()) {
            return BatchDecision.incompatible("MAX_BATCH_SIZE_REACHED");
        }

        Order active = riderActiveOrders.get(0);

        double newPickLat = candidateOrder.getPickupLatitude().doubleValue();
        double newPickLng = candidateOrder.getPickupLongitude().doubleValue();
        double newDropLat = candidateOrder.getDeliveryLatitude().doubleValue();
        double newDropLng = candidateOrder.getDeliveryLongitude().doubleValue();

        double actPickLat = active.getPickupLatitude().doubleValue();
        double actPickLng = active.getPickupLongitude().doubleValue();
        double actDropLat = active.getDeliveryLatitude().doubleValue();
        double actDropLng = active.getDeliveryLongitude().doubleValue();

        double pickupFromActivePickup = GeoMath.haversineKm(actPickLat, actPickLng, newPickLat, newPickLng);
        double pickupFromActiveDrop = GeoMath.haversineKm(actDropLat, actDropLng, newPickLat, newPickLng);
        double pickupDetourKm = Math.min(pickupFromActivePickup, pickupFromActiveDrop);
        if (pickupDetourKm > cfg.getMaxPickupDetourKm()) {
            return BatchDecision.incompatible("PICKUP_TOO_FAR_FROM_ROUTE");
        }

        double dropDistanceKm = GeoMath.haversineKm(actDropLat, actDropLng, newDropLat, newDropLng);
        if (dropDistanceKm > cfg.getMaxDropDetourKm()) {
            return BatchDecision.incompatible("DROP_LOCATION_TOO_FAR");
        }

        // Compare shorter batched drop-off order vs active order's solo delivery leg
        double soloActiveLegKm = GeoMath.haversineKm(actPickLat, actPickLng, actDropLat, actDropLng);
        double dropActiveFirstKm = pickupFromActivePickup
                + GeoMath.haversineKm(newPickLat, newPickLng, actDropLat, actDropLng)
                + dropDistanceKm;
        double dropNewFirstKm = pickupFromActivePickup
                + GeoMath.haversineKm(newPickLat, newPickLng, newDropLat, newDropLng)
                + dropDistanceKm;
        double extraDetourKm = Math.max(0.0, Math.min(dropActiveFirstKm, dropNewFirstKm) - soloActiveLegKm);

        if (extraDetourKm > cfg.getMaxExtraDetourKm()) {
            return BatchDecision.incompatible("EXTRA_DETOUR_EXCEEDS_LIMIT");
        }

        double score = Math.max(0.0, riderToNewPickupKm - batchBonusKm);
        return BatchDecision.eligible(true, active.getId(), round3(extraDetourKm), score);
    }

    private static double round3(double v) {
        return Math.round(v * 1000.0) / 1000.0;
    }

    public record BatchDecision(
            boolean eligible,
            boolean batched,
            Long batchOrderId,
            double extraDetourKm,
            double rankingScore,
            String reason
    ) {
        public static BatchDecision eligible(boolean batched, Long batchOrderId, double extraDetourKm, double rankingScore) {
            return new BatchDecision(true, batched, batchOrderId, extraDetourKm, rankingScore,
                    batched ? "ROUTE_COMPATIBLE" : "IDLE_RIDER");
        }

        public static BatchDecision incompatible(String reason) {
            return new BatchDecision(false, false, null, Double.MAX_VALUE, Double.MAX_VALUE, reason);
        }
    }
}
