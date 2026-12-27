package com.example.refund_kafka_lab.entity;

import com.example.refund_kafka_lab.domain.RefundState;
import jakarta.persistence.*;

import java.time.Instant;

@Entity
@Table(name = "refund_status")
public class RefundStatus {

    @Id
    private String requestId;
    private String customerId;

    @Enumerated(EnumType.STRING)
    private RefundState status;

    private Instant updatedAt;

    protected RefundStatus(){}

    public RefundStatus(String requestId, String customerId, RefundState status, Instant updatedAt) {
        this.requestId = requestId;
        this.customerId = customerId;
        this.status = status;
        this.updatedAt = updatedAt;
    }

    public String getRequestId() {
        return requestId;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public RefundState getStatus() {
        return status;
    }

    public void setStatus(RefundState status) {
        this.status = status;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
