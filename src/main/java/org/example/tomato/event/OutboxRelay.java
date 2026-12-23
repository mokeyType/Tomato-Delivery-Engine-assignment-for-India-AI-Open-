package org.example.tomato.event;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxRelay {

    private static final int BATCH_SIZE = 50;
    private static final long LEASE_SECONDS = 30;
    private static final long SEND_TIMEOUT_SECONDS = 15;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final TomatoProperties properties;

    @Scheduled(fixedDelayString = "${tomato.dispatch.outbox-poll-ms:250}")
    public void publishPendingEvents() {
        List<ClaimedEvent> claimed = claimBatch();
        if (claimed.isEmpty()) {
            return;
        }
        String topic = properties.getDispatch().getTopicEvents();
        String claimToken = claimed.get(0).claimToken();

        // Dispatch all Kafka sends concurrently strictly OUTSIDE any database transaction/lock
        List<PendingSend> sends = new ArrayList<>(claimed.size());
        for (ClaimedEvent evt : claimed) {
            try {
                String envelope = objectMapper.writeValueAsString(Map.of(
                        "event_id", evt.eventId(),
                        "event_type", evt.eventType(),
                        "aggregate_type", evt.aggregateType(),
                        "aggregate_id", evt.aggregateId(),
                        "payload", evt.payloadJson()
                ));
                CompletableFuture<?> future = kafkaTemplate.send(topic, String.valueOf(evt.aggregateId()), envelope);
                sends.add(new PendingSend(evt, future));
            } catch (Exception ex) {
                scheduleRetry(evt, ex);
            }
        }

        List<Long> publishedIds = new ArrayList<>(sends.size());
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(SEND_TIMEOUT_SECONDS);
        for (PendingSend send : sends) {
            try {
                long remainingNanos = Math.max(0L, deadlineNanos - System.nanoTime());
                send.future().get(remainingNanos, TimeUnit.NANOSECONDS);
                publishedIds.add(send.event().id());
            } catch (Exception ex) {
                scheduleRetry(send.event(), ex);
            }
        }

        if (!publishedIds.isEmpty()) {
            Instant publishedAt = Instant.now();
            transactionTemplate.executeWithoutResult(status ->
                    outboxEventRepository.markPublishedBatch(publishedIds, claimToken, publishedAt));
        }
    }

    private void scheduleRetry(ClaimedEvent evt, Exception ex) {
        int backoffSeconds = Math.min(60, 1 << Math.min(6, evt.attempts()));
        String errorMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
        if (errorMsg.length() > 490) {
            errorMsg = errorMsg.substring(0, 490);
        }
        final String finalErr = errorMsg;
        log.warn("Failed to publish outbox event {} (attempt {}): {}", evt.eventId(), evt.attempts(), finalErr);
        transactionTemplate.executeWithoutResult(status ->
                outboxEventRepository.markRetry(
                        evt.id(), evt.claimToken(), Instant.now().plusSeconds(backoffSeconds), finalErr));
    }

    private List<ClaimedEvent> claimBatch() {
        List<ClaimedEvent> result = transactionTemplate.execute(status -> {
            Instant now = Instant.now();
            List<Long> candidateIds = outboxEventRepository.findClaimableEventIds(now, PageRequest.of(0, BATCH_SIZE));
            if (candidateIds.isEmpty()) {
                return List.of();
            }
            String token = UUID.randomUUID().toString();
            Instant leaseUntil = now.plusSeconds(LEASE_SECONDS);
            // Single atomic conditional UPDATE + single SELECT (works identically on MySQL 8 AND TiDB Serverless)
            int updated = outboxEventRepository.claimEvents(candidateIds, token, leaseUntil, now);
            if (updated == 0) {
                return List.of();
            }
            List<OutboxEvent> rows = outboxEventRepository.findByClaimTokenOrderByIdAsc(token);
            List<ClaimedEvent> claimed = new ArrayList<>(rows.size());
            for (OutboxEvent e : rows) {
                claimed.add(new ClaimedEvent(
                        e.getId(), e.getEventId(), e.getEventType(),
                        e.getAggregateType(), e.getAggregateId(), e.getPayload(),
                        token, e.getAttempts()
                ));
            }
            return claimed;
        });
        return result == null ? List.of() : result;
    }

    private record PendingSend(ClaimedEvent event, CompletableFuture<?> future) {
    }

    private record ClaimedEvent(
            Long id,
            String eventId,
            String eventType,
            String aggregateType,
            Long aggregateId,
            String payloadJson,
            String claimToken,
            int attempts
    ) {
    }
}
