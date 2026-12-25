package org.example.tomato.event;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.dispatch.DispatchService;
import org.example.tomato.tracking.SseTrackingGateway;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class DispatchKafkaListener {

    private final DispatchService dispatchService;
    private final SseTrackingGateway sseTrackingGateway;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${tomato.dispatch.topic-events:tomato.dispatch.events}",
            concurrency = "${tomato.dispatch.kafka-concurrency:2}"
    )
    public void onDispatchEvent(String message, Acknowledgment acknowledgment) {
        try {
            JsonNode envelope = objectMapper.readTree(message);
            String eventType = envelope.get("event_type").asString();
            long aggregateId = envelope.get("aggregate_id").asLong();
            String aggregateType = envelope.get("aggregate_type").asString();

            switch (eventType) {
                case "order.ready" -> {
                    dispatchService.attemptDispatchOrder(aggregateId);
                    sseTrackingGateway.publishOrderUpdate("STATUS_UPDATE", aggregateId);
                }
                case "capacity.available" -> dispatchService.wakeOldestWaitingOrders(3);
                case "order.assigned" -> sseTrackingGateway.publishOrderUpdate("ASSIGNMENT_UPDATE", aggregateId);
                case "order.status_changed", "order.delivered", "order.cancelled", "assignment.revoked" -> {
                    if ("ORDER".equals(aggregateType)) {
                        sseTrackingGateway.publishOrderUpdate("STATUS_UPDATE", aggregateId);
                    }
                }
                default -> {
                    // offer.created / offer.expired / offer.cancelled are informational on the event stream
                }
            }
            acknowledgment.acknowledge();
        } catch (Exception ex) {
            log.error("Failed processing Kafka event: {}", ex.getMessage(), ex);
            // Acknowledge only after success so broker retries transient failures; all handlers are idempotent
            throw ex;
        }
    }
}
