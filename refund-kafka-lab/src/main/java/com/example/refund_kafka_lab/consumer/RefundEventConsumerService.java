package com.example.refund_kafka_lab.consumer;

import com.example.refund_kafka_lab.event.RefundEvent;
import com.example.refund_kafka_lab.exception.UnsupportedRefundEventTypeException;
import com.example.refund_kafka_lab.service.RefundProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;

@Component
public class RefundEventConsumerService {
    private static final Logger log = LoggerFactory.getLogger(RefundEventConsumerService.class);
    private final RefundProcessingService refundProcessingService;

    RefundEventConsumerService(RefundProcessingService refundProcessingService){
        this.refundProcessingService = refundProcessingService;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    @RetryableTopic(
            attempts ="3",
            backOff = @BackOff(delay = 10000),
            numPartitions = "3",
            replicationFactor = "1",
            autoStartDltHandler = "false",
            exclude = UnsupportedRefundEventTypeException.class
    )
    public void consume(ConsumerRecord<String, RefundEvent> record){
        String key = record.key();
        int partition = record.partition();
        long offset = record.offset();
        RefundEvent event = record.value();
        String eventId = event.eventId();
        String eventType = event.eventType();
        String topic = record.topic();

        log.info("Received event. Key={}, Partition={}, Offset={}, EventId = {}, EventType = {}, topic = {}",
                key, partition, offset, eventId, eventType, topic);

        refundProcessingService.process(event);
    }
}
