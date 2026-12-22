package org.example.tomato.event;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.tomato.common.config.TomatoProperties;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic dispatchEventsTopic(TomatoProperties properties,
                                        @Value("${tomato.dispatch.topic-partitions:2}") int partitions) {
        return TopicBuilder.name(properties.getDispatch().getTopicEvents())
                .partitions(partitions)
                .replicas(1)
                .build();
    }
}
