package org.example.tomato.rider;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.example.tomato.auth.AuthenticatedUser;
import org.example.tomato.auth.SecurityUtils;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.common.error.ApiException;
import org.example.tomato.dispatch.DispatchDtos;
import org.example.tomato.dispatch.DispatchService;
import org.example.tomato.tracking.SseTrackingGateway;
import org.example.tomato.user.UserRole;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/riders")
@RequiredArgsConstructor
@Tag(name = "Riders")
public class RiderController {

    private final RiderLocationService riderLocationService;
    private final DispatchService dispatchService;
    private final SseTrackingGateway sseTrackingGateway;

    @PostMapping("/{id}/location")
    @Operation(summary = "Publish rider GPS ping (stored in Redis GEO + last_seen, never per-ping SQL)")
    public ResponseEntity<Map<String, Object>> updateLocation(
            @PathVariable Long id,
            @Valid @RequestBody LatLng location) {
        AuthenticatedUser actor = SecurityUtils.currentUser();
        if (!actor.hasRole(UserRole.RIDER) || !actor.userId().equals(id)) {
            throw ApiException.forbidden("FORBIDDEN", "Not authorized to update location for this rider.");
        }
        long serverTsMs;
        try {
            serverTsMs = riderLocationService.recordLocationNow(
                    id, location.lat().doubleValue(), location.lng().doubleValue());
        } catch (Exception ex) {
            throw ApiException.serviceUnavailable("LOCATION_STORE_UNAVAILABLE",
                    "Location store is temporarily unavailable.");
        }

        // Broadcast live tracking updates to any customer whose active order is assigned to this rider
        sseTrackingGateway.publishRiderLocationUpdates(id);

        return ResponseEntity.ok(Map.of(
                "rider_id", id,
                "lat", location.lat(),
                "lng", location.lng(),
                "recorded_at", Instant.ofEpochMilli(serverTsMs)
        ));
    }

    @GetMapping("/{id}/offers")
    @Operation(summary = "List matching rider's pending unexpired offers")
    public ResponseEntity<DispatchDtos.OffersResponse> listOffers(@PathVariable Long id) {
        return ResponseEntity.ok(dispatchService.listPendingOffers(SecurityUtils.currentUser(), id));
    }

    @PostMapping("/{id}/offers/{offerId}/accept")
    @Operation(summary = "Atomically accept a pending unexpired offer")
    public ResponseEntity<DispatchDtos.AcceptOfferResponse> acceptOffer(
            @PathVariable Long id,
            @PathVariable Long offerId) {
        return ResponseEntity.ok(dispatchService.acceptOffer(SecurityUtils.currentUser(), id, offerId));
    }
}
