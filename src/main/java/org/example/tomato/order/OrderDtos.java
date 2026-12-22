package org.example.tomato.order;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import org.example.tomato.common.dto.LatLng;
import org.example.tomato.payment.PaymentStatus;

import java.math.BigDecimal;
import java.time.Instant;

public final class OrderDtos {

    private OrderDtos() {
    }

    public record CreateOrderRequest(
            @JsonProperty("restaurant_id")
            @NotNull(message = "restaurant_id is required")
            Long restaurantId,

            @NotNull(message = "total is required")
            @DecimalMin(value = "0.01", message = "total must be positive")
            @Digits(integer = 10, fraction = 2, message = "total must have at most 2 decimal places")
            BigDecimal total,

            @JsonProperty("delivery_location")
            @NotNull(message = "delivery_location is required")
            @Valid
            LatLng deliveryLocation
    ) {
    }

    public record UpdateOrderStatusRequest(
            @NotNull(message = "status is required")
            OrderStatus status,

            @Size(max = 255, message = "reason must be at most 255 characters")
            String reason
    ) {
    }

    public record OrderResponse(
            Long id,
            OrderStatus status,
            BigDecimal total,
            @JsonProperty("payment_status") PaymentStatus paymentStatus,
            @JsonProperty("dispatch_state") DispatchState dispatchState,
            @JsonProperty("customer_id") Long customerId,
            @JsonProperty("restaurant_id") Long restaurantId,
            @JsonProperty("assigned_rider_id") Long assignedRiderId,
            @JsonProperty("pickup_location") LatLng pickupLocation,
            @JsonProperty("delivery_location") LatLng deliveryLocation,
            @JsonProperty("accepted_at") Instant acceptedAt,
            @JsonProperty("ready_at") Instant readyAt,
            @JsonProperty("picked_up_at") Instant pickedUpAt,
            @JsonProperty("delivered_at") Instant deliveredAt,
            @JsonProperty("cancelled_at") Instant cancelledAt,
            @JsonProperty("cancellation_reason") String cancellationReason,
            @JsonProperty("created_at") Instant createdAt
    ) {
    }
}
