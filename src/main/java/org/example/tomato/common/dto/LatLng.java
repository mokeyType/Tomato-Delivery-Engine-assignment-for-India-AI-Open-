package org.example.tomato.common.dto;

import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record LatLng(
        @NotNull(message = "lat is required")
        @DecimalMin(value = "-85.051128", message = "lat must be >= -85.051128")
        @DecimalMax(value = "85.051128", message = "lat must be <= 85.051128")
        BigDecimal lat,

        @NotNull(message = "lng is required")
        @DecimalMin(value = "-180.0", message = "lng must be >= -180")
        @DecimalMax(value = "180.0", message = "lng must be <= 180")
        BigDecimal lng
) {
}
