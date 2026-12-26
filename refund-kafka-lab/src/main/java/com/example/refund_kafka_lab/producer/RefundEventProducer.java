package com.example.refund_kafka_lab.producer;

import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import com.example.refund_kafka_lab.event.RefundEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

@Service
public class RefundEventProducer {
    private final KafkaTemplate<String, RefundEvent> kafkaTemplate;
    private static final Logger log =
            LoggerFactory.getLogger(RefundEventProducer.class);

    @Value("${app.kafka.topic}")
    private String topic;

    RefundEventProducer(KafkaTemplate<String, RefundEvent> kafkaTemplate){
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, RefundEvent>> publish(RefundEvent event){
        return kafkaTemplate.send(topic, event.customerId(), event)
                .whenComplete((result, exception) -> {
                    if(exception == null){
                        int partition = result.getRecordMetadata().partition();
                        long offset = result.getRecordMetadata().offset();

                        System.out.println("Partition is : " + partition);
                        System.out.println("Offset is : " + offset);

                        log.info("Event published. Partition: {}, Offset: {}", partition, offset);
                    } else {
                        System.out.println("Unable to produce the msg : " + exception);

                        log.error("Failed to publish refund event", exception);
                    }
                });
    }
}
