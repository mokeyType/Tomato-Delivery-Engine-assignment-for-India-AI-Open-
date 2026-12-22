package org.example.tomato.event;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;

@Service
@RequiredArgsConstructor
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    /**
     * Persists an outbox event strictly inside the caller's existing database transaction.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEvent enqueue(String aggregateType, Long aggregateId, String eventType, Map<String, Object> payload) {
        String json = objectMapper.writeValueAsString(payload);
        return outboxEventRepository.save(OutboxEvent.create(aggregateType, aggregateId, eventType, json));
    }
}
