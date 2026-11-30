package com.example.kafkalab.producer;

import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topicName;

    public MessageProducer(
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${app.kafka.topics.messages}") String topicName) {

        this.kafkaTemplate = kafkaTemplate;
        this.topicName = topicName;
    }

    public CompletableFuture<SendResult<String, String>> send(String key, String message) {

        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topicName, key, message);

        return future.whenComplete((result, exception) -> {

            if (exception != null) {
                log.error(
                        "Falha ao publicar mensagem no tópico: {}. Key: {}",
                        topicName,
                        key,
                        exception);
                return;
            }

            RecordMetadata metadata = result.getRecordMetadata();

            log.info(
                    "Mensagem aplicada. Topic: {}, Partition: {}, Offset: {}, Key: {}",
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset(),
                    key);
        });
    }
}
