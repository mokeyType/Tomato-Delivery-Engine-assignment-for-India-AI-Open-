package org.example.tomato.dispatch;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.List;

public final class DispatchDtos {

    private DispatchDtos() {
    }

    /**
     * Exact item shape required by GET /api/riders/:id/offers.
     */
    public record OfferSummary(
            @JsonProperty("offer_id") Long offerId,
            @JsonProperty("order_id") Long orderId
    ) {
    }

    /**
     * Exact response shape required by GET /api/riders/:id/offers.
     */
    public record OffersResponse(List<OfferSummary> offers) {
    }

    public record AcceptOfferResponse(
            @JsonProperty("assignment_id") Long assignmentId,
            @JsonProperty("offer_id") Long offerId,
            @JsonProperty("order_id") Long orderId,
            @JsonProperty("rider_id") Long riderId,
            String status,
            @JsonProperty("assigned_at") Instant assignedAt
    ) {
    }
}
