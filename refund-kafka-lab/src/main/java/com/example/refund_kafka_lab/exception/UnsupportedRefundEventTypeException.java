package com.example.refund_kafka_lab.exception;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UnsupportedRefundEventTypeException extends RuntimeException{
    private static final Logger log = LoggerFactory.getLogger(UnsupportedRefundEventTypeException.class);

    public UnsupportedRefundEventTypeException(String message) {
        super(message);
        log.error("Unsupported Retry Exception");
    }
}
