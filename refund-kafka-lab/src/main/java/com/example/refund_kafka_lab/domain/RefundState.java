package com.example.refund_kafka_lab.domain;

public enum RefundState {
    SUBMITTED,
    APPROVED,
    COMPLETED;

    public static RefundState fromEventType(String eventType){
        return switch (eventType) {
            case "RequestSubmitted" -> SUBMITTED;
            case "RequestApproved" -> APPROVED;
            case "RequestCompleted" -> COMPLETED;
            default -> throw new IllegalArgumentException(
                    "Unknown event type: " + eventType);
        };
    }
}
