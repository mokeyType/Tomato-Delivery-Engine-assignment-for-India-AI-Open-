package org.example.tomato.order;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.RequiredArgsConstructor;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.common.util.GeoMath;
import org.example.tomato.dispatch.SurgeEvaluator;
import org.example.tomato.restaurant.Restaurant;
import org.example.tomato.restaurant.RestaurantRepository;
import org.example.tomato.rider.RiderLocationService;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Pre-order serviceability check: verifies restaurant-to-customer distance,
 * live rider availability in Redis GEO, and current surge level before placing an order.
 *
 * - OUT_OF_RANGE: restaurant is farther than maxDeliveryDistanceKm -> not serviceable.
 * - NO_RIDERS_ONLINE: 0 riders online anywhere in the city -> not serviceable right now.
 * - HIGH_DEMAND_BUSY: riders are online (either busy or in high surge) -> STILL serviceable,
 *   with an elevated ETA notice so orders are accepted and queued for when riders free up.
 * - AVAILABLE: free online rider(s) nearby -> serviceable normally.
 */
@Service
@RequiredArgsConstructor
public class ServiceabilityService {

    private final RestaurantRepository restaurantRepository;
    private final RiderLocationService riderLocationService;
    private final SurgeEvaluator surgeEvaluator;
    private final TomatoProperties properties;

    public ServiceabilityResponse check(Long restaurantId, double deliveryLat, double deliveryLng) {
        Restaurant restaurant = restaurantRepository.findById(restaurantId)
                .orElseThrow(() -> ApiException.notFound("RESTAURANT_NOT_FOUND", "Restaurant not found."));

        double restLat = restaurant.getLatitude().doubleValue();
        double restLng = restaurant.getLongitude().doubleValue();
        double distanceKm = round2(GeoMath.haversineKm(restLat, restLng, deliveryLat, deliveryLng));
        double maxDistKm = properties.getServiceability().getMaxDeliveryDistanceKm();
        double searchRadiusKm = properties.getServiceability().getSearchRadiusKm();

        SurgeEvaluator.SurgeSnapshot surge = surgeEvaluator.evaluateCurrent();
        long totalOnlineRiders = surge.onlineRiders();

        if (distanceKm > maxDistKm) {
            return new ServiceabilityResponse(
                    false,
                    Availability.OUT_OF_RANGE,
                    restaurantId,
                    distanceKm,
                    maxDistKm,
                    0,
                    totalOnlineRiders,
                    surge.surgeLevel(),
                    null,
                    "Restaurant is " + distanceKm + " km away (outside the " + maxDistKm + " km delivery zone)."
            );
        }

        if (totalOnlineRiders <= 0) {
            return new ServiceabilityResponse(
                    false,
                    Availability.NO_RIDERS_ONLINE,
                    restaurantId,
                    distanceKm,
                    maxDistKm,
                    0,
                    0,
                    surge.surgeLevel(),
                    null,
                    "No riders are currently online in your area. Please try again shortly."
            );
        }

        List<RiderLocationService.CandidateRider> nearbyFree =
                riderLocationService.findNearestEligibleRiders(restLat, restLng, searchRadiusKm, 50);
        int nearbyCount = nearbyFree == null ? 0 : nearbyFree.size();

        long baseEta = GeoMath.estimateEtaSeconds(
                distanceKm,
                properties.getTracking().getRoadDistanceFactor(),
                properties.getTracking().getAvgSpeedKmh()
        );
        // Add estimated prep/pickup buffer (10 min) + surge wait when busy
        long etaSeconds = baseEta + 600L + surge.estimatedExtraWaitSeconds();

        if (nearbyCount == 0 || surge.surgeLevel() == SurgeEvaluator.SurgeLevel.HIGH) {
            String msg = surge.delayNotice() != null
                    ? surge.delayNotice()
                    : "All nearby riders are currently busy — your order can still be placed and will be assigned as soon as a rider frees up.";
            return new ServiceabilityResponse(
                    true,
                    Availability.HIGH_DEMAND_BUSY,
                    restaurantId,
                    distanceKm,
                    maxDistKm,
                    nearbyCount,
                    totalOnlineRiders,
                    surge.surgeLevel(),
                    etaSeconds,
                    msg
            );
        }

        return new ServiceabilityResponse(
                true,
                Availability.AVAILABLE,
                restaurantId,
                distanceKm,
                maxDistKm,
                nearbyCount,
                totalOnlineRiders,
                surge.surgeLevel(),
                etaSeconds,
                "Serviceable — riders available nearby."
        );
    }

    public void assertServiceableIfEnforced(Long restaurantId, double deliveryLat, double deliveryLng) {
        if (!properties.getServiceability().isEnforceOnOrder()) {
            return;
        }
        ServiceabilityResponse res = check(restaurantId, deliveryLat, deliveryLng);
        if (!res.serviceable()) {
            if (res.availability() == Availability.OUT_OF_RANGE) {
                throw ApiException.unprocessable("OUT_OF_DELIVERY_ZONE", res.message());
            }
            throw ApiException.serviceUnavailable("NO_RIDERS_AVAILABLE", res.message());
        }
    }

    private static double round2(double v) {
        return Math.round(v * 100.0) / 100.0;
    }

    public enum Availability {
        AVAILABLE,
        HIGH_DEMAND_BUSY,
        NO_RIDERS_ONLINE,
        OUT_OF_RANGE
    }

    public record ServiceabilityResponse(
            boolean serviceable,
            Availability availability,
            @JsonProperty("restaurant_id") Long restaurantId,
            @JsonProperty("distance_km") double distanceKm,
            @JsonProperty("max_delivery_distance_km") double maxDeliveryDistanceKm,
            @JsonProperty("online_riders_nearby") int onlineRidersNearby,
            @JsonProperty("total_online_riders") long totalOnlineRiders,
            @JsonProperty("surge_level") SurgeEvaluator.SurgeLevel surgeLevel,
            @JsonProperty("estimated_eta_seconds") Long estimatedEtaSeconds,
            String message
    ) {
    }
}
