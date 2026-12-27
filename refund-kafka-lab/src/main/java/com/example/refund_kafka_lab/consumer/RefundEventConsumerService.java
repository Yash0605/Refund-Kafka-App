package com.example.refund_kafka_lab.consumer;

import com.example.refund_kafka_lab.event.RefundEvent;
import com.example.refund_kafka_lab.service.RefundProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class RefundEventConsumerService {
    private static final Logger log = LoggerFactory.getLogger(RefundEventConsumerService.class);
    private final RefundProcessingService refundProcessingService;

    RefundEventConsumerService(RefundProcessingService refundProcessingService){
        this.refundProcessingService = refundProcessingService;
    }

    @KafkaListener(topics = "${app.kafka.topic}")
    public void consume(ConsumerRecord<String, RefundEvent> record){
        String key = record.key();
        int partition = record.partition();
        long offset = record.offset();
        RefundEvent event = record.value();
        String eventId = event.eventId();
        String eventType = event.eventType();

        log.info("Received event. Key={}, Partition={}, Offset={}, EventId = {}, EventType = {}",
                key, partition, offset, eventId, eventType);

        refundProcessingService.process(event);
    }
}
