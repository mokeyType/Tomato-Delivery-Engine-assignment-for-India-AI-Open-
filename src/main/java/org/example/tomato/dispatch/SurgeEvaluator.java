package org.example.tomato.dispatch;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.order.OrderRepository;
import org.example.tomato.rider.RiderLocationService;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Bonus: Surge-aware assignment evaluator.
 * Computes live demand (READY/WAITING orders) vs supply (online riders in Redis)
 * to dynamically expand search radius and boost route-batching priority under load,
 * without ever relaxing capacity or double-assignment invariants.
 */
@Component
@RequiredArgsConstructor
public class SurgeEvaluator {

    private static final long CACHE_TTL_MS = 2_000L;

    private final OrderRepository orderRepository;
    private final RiderLocationService riderLocationService;
    private final TomatoProperties properties;
    private volatile CachedSnapshot cached;

    public SurgeSnapshot evaluateCurrent() {
        long nowMs = System.currentTimeMillis();
        CachedSnapshot c = cached;
        if (c != null && (nowMs - c.capturedAtMs()) < CACHE_TTL_MS) {
            return c.snapshot();
        }
        long waitingOrders = orderRepository.countWaitingOrders();
        long onlineRiders = riderLocationService.countOnlineRiders();
        SurgeSnapshot snap = calculate(waitingOrders, onlineRiders);
        cached = new CachedSnapshot(snap, nowMs);
        return snap;
    }

    private record CachedSnapshot(SurgeSnapshot snapshot, long capturedAtMs) {
    }

    public SurgeSnapshot calculate(long waitingOrders, long onlineRiders) {
        double baseRadius = properties.getDispatch().getRadiusKm();
        double baseBonus = properties.getBatching().getBatchBonusKm();
        TomatoProperties.Surge cfg = properties.getSurge();
        Instant now = Instant.now();

        if (!cfg.isEnabled() || waitingOrders <= 0) {
            double ratio = (onlineRiders > 0 && waitingOrders > 0)
                    ? round2((double) waitingOrders / onlineRiders)
                    : 0.0;
            return new SurgeSnapshot(waitingOrders, onlineRiders, ratio, SurgeLevel.NORMAL,
                    baseRadius, baseBonus, 0L, null, now);
        }

        double ratio = onlineRiders > 0
                ? round2((double) waitingOrders / onlineRiders)
                : Math.max(cfg.getHighThreshold(), waitingOrders);

        if (ratio >= cfg.getHighThreshold()) {
            double radius = Math.min(cfg.getMaxRadiusKm(), round2(baseRadius * cfg.getHighRadiusMultiplier()));
            return new SurgeSnapshot(waitingOrders, onlineRiders, ratio, SurgeLevel.HIGH,
                    radius, cfg.getHighBatchBonusKm(), 600L,
                    "Very high surge — orders remain accepted and queued, but pickup & delivery will take longer than usual (~10 min extra).",
                    now);
        }
        if (ratio >= cfg.getModerateThreshold()) {
            double radius = Math.min(cfg.getMaxRadiusKm(), round2(baseRadius * cfg.getModerateRadiusMultiplier()));
            return new SurgeSnapshot(waitingOrders, onlineRiders, ratio, SurgeLevel.MODERATE,
                    radius, cfg.getModerateBatchBonusKm(), 300L,
                    "High demand — orders are still accepted, and delivery may take a little longer (~5 min extra).",
                    now);
        }
        return new SurgeSnapshot(waitingOrders, onlineRiders, ratio, SurgeLevel.NORMAL,
                baseRadius, baseBonus, 0L, null, now);
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    public enum SurgeLevel {
        NORMAL,
        MODERATE,
        HIGH
    }

    public record SurgeSnapshot(
            @JsonProperty("waiting_orders") long waitingOrders,
            @JsonProperty("online_riders") long onlineRiders,
            @JsonProperty("surge_ratio") double surgeRatio,
            @JsonProperty("surge_level") SurgeLevel surgeLevel,
            @JsonProperty("effective_radius_km") double effectiveRadiusKm,
            @JsonProperty("effective_batch_bonus_km") double effectiveBatchBonusKm,
            @JsonProperty("estimated_extra_wait_seconds") long estimatedExtraWaitSeconds,
            @JsonProperty("delay_notice") String delayNotice,
            @JsonProperty("observed_at") Instant observedAt
    ) {
    }
}
