package com.example.refund_kafka_lab.producer;

import com.example.refund_kafka_lab.event.RefundEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletableFuture;

@RestController
public class RefundEventProducerController {
    private final RefundEventProducer refundEventProducer;
    private static final Logger log = LoggerFactory.getLogger(RefundEventProducerController.class);

    RefundEventProducerController(RefundEventProducer refundEventProducer){
        this.refundEventProducer = refundEventProducer;
    }

    @PostMapping("/api/refund-events")
    public CompletableFuture<ResponseEntity<String>> publish(@Valid @RequestBody RefundEvent event){
        return refundEventProducer.publish(event)
                .thenApply(result -> {
                    var metadata = result.getRecordMetadata();

                    return ResponseEntity.ok("Published to partition " + metadata.partition()
                            + ", offset " + metadata.offset());
                })
                .exceptionally(exception -> {
                    log.error("Event publication failed", exception);

                    return ResponseEntity
                            .status(HttpStatus.INTERNAL_SERVER_ERROR)
                            .body("Failed to publish event");
                });
    }
}
