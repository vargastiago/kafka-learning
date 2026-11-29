package com.example.kafkalab.producer;

import java.util.concurrent.CompletableFuture;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.kafkalab.model.MessageRequest;

@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessageProducer messageProducer;

    public MessageController(MessageProducer messageProducer) {
        this.messageProducer = messageProducer;
    }

    @PostMapping
    public CompletableFuture<ResponseEntity<String>> publish(
            @RequestBody MessageRequest request) {

        return messageProducer
                .send(request.key(), request.message())
                .thenApply(result -> ResponseEntity.accepted()
                        .body("""
                                Message published successfully.
                                Topic: %s
                                Partition: %s
                                Offset: %d
                                """.formatted(
                                result.getRecordMetadata().topic(),
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset())))
                .exceptionally(exception -> ResponseEntity.internalServerError()
                        .body("Failed to publish message."));
    }
}
