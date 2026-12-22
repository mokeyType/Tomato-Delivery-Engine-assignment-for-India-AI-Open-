package org.example.tomato.evaluation;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.example.tomato.common.dto.LatLng;

import java.util.List;

public final class EvalDtos {

    private EvalDtos() {
    }

    /**
     * Exact request contract for POST /api/eval/actors.
     */
    public record CreateActorsRequest(
            @Min(0) @Max(1000) int riders,
            @Min(0) @Max(500) int restaurants,
            @Min(0) @Max(2000) int customers,
            @NotNull @Valid LatLng near,
            @JsonProperty("rider_capacity") @Min(1) @Max(20) Integer riderCapacity
    ) {
        public int effectiveRiderCapacity() {
            return riderCapacity != null ? riderCapacity : 2;
        }
    }

    public record EvalRider(Long id, String token, int capacity) {
    }

    public record EvalRestaurant(Long id, String token) {
    }

    public record EvalCustomer(Long id, String token) {
    }

    /**
     * Exact response contract for POST /api/eval/actors.
     */
    public record CreateActorsResponse(
            List<EvalRider> riders,
            List<EvalRestaurant> restaurants,
            List<EvalCustomer> customers
    ) {
    }
}
