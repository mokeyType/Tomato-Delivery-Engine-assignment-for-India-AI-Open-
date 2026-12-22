package org.example.tomato.tracking;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.order.DispatchState;
import org.example.tomato.order.OrderStatus;

import java.time.Instant;

public final class TrackingDtos {

    private TrackingDtos() {
    }

    public record TrackingEvent(
            String type,
            @JsonProperty("order_id") Long orderId,
            OrderStatus status,
            @JsonProperty("dispatch_state") DispatchState dispatchState,
            @JsonProperty("assigned_rider_id") Long assignedRiderId,
            @JsonProperty("rider_location") LatLng riderLocation,
            @JsonProperty("eta_seconds") Long etaSeconds,
            Instant timestamp
    ) {
    }
}
