package com.example.kafkalab.exception;

public class TemporaryProcessingException extends RuntimeException {

    public TemporaryProcessingException(String message) {
        super(message);
    }
}
