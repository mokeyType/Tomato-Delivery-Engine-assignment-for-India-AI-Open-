package org.example.tomato.event;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.tomato.common.config.TomatoProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic dispatchEventsTopic(TomatoProperties properties) {
        return TopicBuilder.name(properties.getDispatch().getTopicEvents())
                .partitions(3)
                .replicas(1)
                .build();
    }
}
