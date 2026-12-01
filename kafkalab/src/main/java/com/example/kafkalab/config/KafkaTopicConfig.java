package com.example.kafkalab.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic messagesTopic(@Value("${app.kafka.topics.messages}") String topicName) {

        return TopicBuilder.name(topicName)
                .partitions(3)
                .replicas(3)
                .build();
    }

    @Bean
    public NewTopic messagesDltTopic(@Value("${app.kafka.topics.messages-dlt}") String topicName) {

        return TopicBuilder.name(topicName)
                .partitions(3)
                .replicas(3)
                .build();
    }

    @Bean
    public NewTopic ordersTopic(@Value("${app.kafka.topics.orders}") String topicName) {

        return TopicBuilder.name(topicName)
                .partitions(3)
                .replicas(3)
                .build();
    }
}
