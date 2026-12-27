package org.example.tomato.tracking;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.example.tomato.dispatch.AssignmentRepository;
import org.example.tomato.order.OrderStatus;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages active SSE tracking connections, heartbeats, terminal cleanup, and Redis Pub/Sub fanout.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SseTrackingGateway {

    private static final int MAX_EMITTERS_PER_ORDER = 50;

    private final ConcurrentHashMap<Long, Set<SseEmitter>> emittersByOrder = new ConcurrentHashMap<>();

    private final TrackingService trackingService;
    private final AssignmentRepository assignmentRepository;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final TomatoProperties properties;

    public SseEmitter subscribe(Long orderId, TrackingDtos.TrackingEvent initialSnapshot) {
        long timeoutMs = properties.getTracking().getSseTimeoutMs();
        SseEmitter emitter = new SseEmitter(timeoutMs);

        Set<SseEmitter> set = emittersByOrder.computeIfAbsent(orderId, k -> ConcurrentHashMap.newKeySet());
        if (set.size() >= MAX_EMITTERS_PER_ORDER) {
            emitter.complete();
            return emitter;
        }
        set.add(emitter);

        Runnable cleanup = () -> removeEmitter(orderId, emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(ex -> cleanup.run());

        try {
            emitter.send(SseEmitter.event()
                    .name("tracking")
                    .data(objectMapper.writeValueAsString(initialSnapshot)));
            if (initialSnapshot.status() != null && initialSnapshot.status().isTerminal()) {
                emitter.complete();
                removeEmitter(orderId, emitter);
            }
        } catch (IOException ex) {
            removeEmitter(orderId, emitter);
        }
        return emitter;
    }

    /**
     * Publishes a tracking update to Redis Pub/Sub for multi-instance fanout and also delivers locally
     * if Redis Pub/Sub is unavailable.
     */
    public void publishOrderUpdate(String eventType, Long orderId) {
        TrackingDtos.TrackingEvent event = trackingService.buildSnapshotForEvent(eventType, orderId);
        if (event == null) {
            return;
        }
        publishEvent(event);
    }

    public void publishEvent(TrackingDtos.TrackingEvent event) {
        if (event == null) {
            return;
        }
        try {
            String json = objectMapper.writeValueAsString(event);
            redisTemplate.convertAndSend(properties.getTracking().getPubsubChannel(), json);
        } catch (Exception ex) {
            log.warn("Redis Pub/Sub unavailable for order {}, falling back to local SSE delivery: {}",
                    event.orderId(), ex.getMessage());
            deliverLocally(event);
        }
    }

    public void publishRiderLocationUpdates(Long riderId) {
        List<Long> activeOrders = assignmentRepository.findActiveOrderIdsByRiderId(riderId);
        for (Long orderId : activeOrders) {
            publishOrderUpdate("LOCATION_UPDATE", orderId);
        }
    }

    public void deliverLocally(TrackingDtos.TrackingEvent event) {
        Set<SseEmitter> emitters = emittersByOrder.get(event.orderId());
        if (emitters == null || emitters.isEmpty()) {
            return;
        }
        String payload = objectMapper.writeValueAsString(event);
        boolean terminal = event.status() != null && event.status().isTerminal();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("tracking").data(payload));
                if (terminal) {
                    emitter.complete();
                    removeEmitter(event.orderId(), emitter);
                }
            } catch (Exception ex) {
                removeEmitter(event.orderId(), emitter);
            }
        }
    }

    @Scheduled(fixedDelayString = "${tomato.tracking.heartbeat-seconds:15}000")
    public void sendHeartbeats() {
        for (var entry : emittersByOrder.entrySet()) {
            Long orderId = entry.getKey();
            for (SseEmitter emitter : entry.getValue()) {
                try {
                    emitter.send(SseEmitter.event().comment("heartbeat"));
                } catch (Exception ex) {
                    removeEmitter(orderId, emitter);
                }
            }
        }
    }

    private void removeEmitter(Long orderId, SseEmitter emitter) {
        Set<SseEmitter> set = emittersByOrder.get(orderId);
        if (set != null) {
            set.remove(emitter);
            if (set.isEmpty()) {
                emittersByOrder.remove(orderId, set);
            }
        }
    }
}
