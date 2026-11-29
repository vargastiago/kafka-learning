package com.example.kafkalab.model;

public record MessageRequest(
        String key,
        String message) {
}
