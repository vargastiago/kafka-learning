package com.example.kafkalab.consumer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import com.example.kafkalab.exception.InvalidMessageException;
import com.example.kafkalab.exception.TemporaryProcessingException;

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

        if (record.value().startsWith("INVALID")) {
            throw new InvalidMessageException("A mensagem não passou pela validação.");
        }

        if (record.value().startsWith("FAIL")) {
            throw new TemporaryProcessingException("Falha temporária simulada no processamento.");
        }

        log.info("Mensagem processada com sucesso: {}", record.value());
    }

    @KafkaListener(topics = "${app.kafka.topics.messages-dlt}", groupId = "messages-dlt-inspector")
    public void consumeDlt(ConsumerRecord<String, String> record) {

        var headers = record.headers();
        var originalTopic = headers.lastHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC);
        var originalPartition = headers.lastHeader(KafkaHeaders.DLT_ORIGINAL_PARTITION);
        var originalOffset = headers.lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET);
        var exceptionClass = headers.lastHeader(KafkaHeaders.DLT_EXCEPTION_FQCN);
        var exceptionMessage = headers.lastHeader(KafkaHeaders.DLT_EXCEPTION_MESSAGE);

        log.warn("""
                Mensagem recebida na DLT!
                DLT Topic: {}
                DLT Partition: {}
                DLT Offset: {}
                Original Topic: {}
                Original Partition: {}
                Original Offset: {}
                Key: {}
                Value: {}
                Exception: {}
                Exception Message: {}
                """,
                record.topic(),
                record.partition(),
                record.offset(),
                headerAsString(originalTopic),
                headerAsInteger(originalPartition),
                headerAsLong(originalOffset),
                record.key(),
                record.value(),
                headerAsString(exceptionClass),
                headerAsString(exceptionMessage));
    }

    private static String headerAsString(Header header) {
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static Integer headerAsInteger(Header header) {
        if (header == null) {
            return null;
        }

        var value = header.value();
        if (value.length != Integer.BYTES) {
            throw new IllegalArgumentException("Invalid integer header: " + header.key());
        }

        return ByteBuffer.wrap(value).getInt();
    }

    private static Long headerAsLong(Header header) {
        if (header == null) {
            return null;
        }

        var value = header.value();
        if (value.length != Long.BYTES) {
            throw new IllegalArgumentException("Invalid long header: " + header.key());
        }

        return ByteBuffer.wrap(value).getLong();
    }
}
