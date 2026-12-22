package org.example.tomato.tracking;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.tomato.common.config.TomatoProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class TrackingRedisConfig {

    private final TomatoProperties properties;
    private final SseTrackingGateway sseTrackingGateway;
    private final ObjectMapper objectMapper;

    @Bean
    public RedisMessageListenerContainer trackingListenerContainer(RedisConnectionFactory connectionFactory) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        MessageListener listener = (Message message, byte[] pattern) -> {
            try {
                String json = new String(message.getBody(), StandardCharsets.UTF_8);
                TrackingDtos.TrackingEvent event = objectMapper.readValue(json, TrackingDtos.TrackingEvent.class);
                sseTrackingGateway.deliverLocally(event);
            } catch (Exception ex) {
                log.warn("Failed to process tracking Pub/Sub event: {}", ex.getMessage());
            }
        };
        container.addMessageListener(listener, new ChannelTopic(properties.getTracking().getPubsubChannel()));
        return container;
    }
}
