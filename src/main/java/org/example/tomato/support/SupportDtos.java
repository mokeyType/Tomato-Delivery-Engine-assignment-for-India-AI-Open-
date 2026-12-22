package org.example.tomato.support;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.example.tomato.order.OrderStatus;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public final class SupportDtos {

    private SupportDtos() {
    }

    public record DelayClassification(
            @JsonProperty("order_id") Long orderId,
            OrderStatus status,
            DelayReason reason,
            boolean delayed,
            Map<String, Object> evidence,
            @JsonProperty("observed_at") Instant observedAt
    ) {
    }

    public record SupportAskRequest(
            @JsonProperty("order_id") Long orderId,
            String question
    ) {
    }

    public record SupportAskResponse(
            @JsonProperty("order_id") Long orderId,
            String answer,
            boolean grounded,
            String source,
            DelayReason delayReason,
            @JsonProperty("tools_used") List<String> toolsUsed,
            @JsonProperty("observed_at") Instant observedAt
    ) {
    }

    public record OpsDelaysPageResponse(
            List<DelayClassification> items,
            int page,
            int size,
            @JsonProperty("total_elements") long totalElements,
            @JsonProperty("total_pages") int totalPages
    ) {
    }
}
