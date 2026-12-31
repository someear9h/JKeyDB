package com.pm.javadynamodb.exception;

public class SortKeyMissingException extends RuntimeException {
    public SortKeyMissingException(String message) {
        super(message);
    }
}
