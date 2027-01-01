package com.example.refund_kafka_lab.service;

import com.example.refund_kafka_lab.domain.RefundState;
import com.example.refund_kafka_lab.entity.ProcessedEvent;
import com.example.refund_kafka_lab.entity.RefundStatus;
import com.example.refund_kafka_lab.event.RefundEvent;
import com.example.refund_kafka_lab.repository.ProcessedEventRepository;
import com.example.refund_kafka_lab.repository.RefundStatusRepository;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class RefundProcessingService {
    private final ProcessedEventRepository processedEventRepository;
    private final RefundStatusRepository refundStatusRepository;
    private static final Logger log = LoggerFactory.getLogger(RefundProcessingService.class);
    private final AtomicBoolean seenEvent = new AtomicBoolean(false);

    @PersistenceContext
    EntityManager entityManager;

    RefundProcessingService(ProcessedEventRepository processedEventRepository, RefundStatusRepository refundStatusRepository){
        this.refundStatusRepository = refundStatusRepository;
        this.processedEventRepository = processedEventRepository;
    }

    @Transactional
    public void process(RefundEvent event) {
        // check dup event id
        if (processedEventRepository.existsById(event.eventId())) {
            log.info("Event with id {} already exists!!", event.eventId());
            return;
        }

        entityManager.persist(new ProcessedEvent(event.eventId(), Instant.now()));

        entityManager.flush();

        log.info("Flushed event!!");

        if ("evt-nonblocking-001".equals(event.eventId())
                && seenEvent.compareAndSet(false, true)) {
            throw new IllegalStateException("Simulated temporary failure");
        }

        Optional<RefundStatus> refundStatus = refundStatusRepository.findById(event.requestId());
        RefundState mappedRefundStatus = RefundState.fromEventType(event.eventType());

        if (refundStatus.isEmpty()) {
            RefundStatus refundStatusEntity = new RefundStatus(event.requestId(), event.customerId(), mappedRefundStatus, Instant.now());
            refundStatusRepository.save(refundStatusEntity);

            log.info("Created Refund!!");
        } else {
            refundStatus.get().setStatus(mappedRefundStatus);
            refundStatus.get().setUpdatedAt(Instant.now());

            log.info("Updated Refund!!");
        }
    }
}
