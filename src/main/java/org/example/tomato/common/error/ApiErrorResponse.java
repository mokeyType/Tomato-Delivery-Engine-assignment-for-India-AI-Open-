package org.example.tomato.common.error;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;

/**
 * Canonical API error envelope across all endpoints:
 * code, message, timestamp, request_id, details.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiErrorResponse(
        String code,
        String message,
        Instant timestamp,
        @JsonProperty("request_id") String requestId,
        Map<String, Object> details
) {
    public static ApiErrorResponse of(String code, String message, String requestId) {
        return new ApiErrorResponse(code, message, Instant.now(), requestId, Map.of());
    }

    public static ApiErrorResponse of(String code, String message, String requestId, Map<String, Object> details) {
        return new ApiErrorResponse(code, message, Instant.now(), requestId, details == null ? Map.of() : details);
    }
}
