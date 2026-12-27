package com.example.refund_kafka_lab.repository;

import com.example.refund_kafka_lab.entity.RefundStatus;
import org.springframework.data.jpa.repository.JpaRepository;

public interface RefundStatusRepository extends JpaRepository<RefundStatus, String> {
}
