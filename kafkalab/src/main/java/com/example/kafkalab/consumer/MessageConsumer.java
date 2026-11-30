package com.example.kafkalab.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);

    @KafkaListener(topics = "${app.kafka.topics.messages}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {

        log.info("""
                Mensagem recebida!
                Thread: {}
                Topic: {}
                Partition: {}
                Offset: {}
                Key: {}
                Value: {}
                """,
                Thread.currentThread().getName(),
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value());

        if (record.value().contains("FAIL")) {
            throw new RuntimeException("Falha simulada durante o processamento da mensagem.");
        }

        log.info("Mensagem processada com sucesso: {}", record.value());
    }

    @KafkaListener(topics = "${app.kafka.topics.messages-dlt}", groupId = "messages-dlt-inspector")
    public void consumeDlt(ConsumerRecord<String, String> record) {

        log.warn("""
                Mensagem recebida na DLT!
                Topic: {}
                Partition: {}
                Offset: {}
                Key: {}
                Value: {}
                """,
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value());
    }
}
