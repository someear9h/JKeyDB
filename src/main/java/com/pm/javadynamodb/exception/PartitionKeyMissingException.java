package com.pm.javadynamodb.exception;


public class PartitionKeyMissingException extends RuntimeException {
    public PartitionKeyMissingException(String message) {
        super(message);
    }
}
