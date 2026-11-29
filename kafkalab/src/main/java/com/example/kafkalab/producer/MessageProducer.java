package com.example.kafkalab.producer;

import java.util.concurrent.CompletableFuture;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class MessageProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topicName;

    public MessageProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${app.kafka.topics.messages}") String topicName) {

        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public CompletableFuture<SendResult<String, String>> send(String key, String message) {

        return kafkaTemplate.send(topicName, key, message);
    }
}
