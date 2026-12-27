package com.example.refund_kafka_lab.repository;

import com.example.refund_kafka_lab.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {
}
