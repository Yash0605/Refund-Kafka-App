package com.example.refund_kafka_lab.config;

import com.example.refund_kafka_lab.exception.UnsupportedRefundEventTypeException;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerConfig {

//    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> eventKafkaTemplate){
        FixedBackOff fixedBackOff = new FixedBackOff(10000, 2);

        DeadLetterPublishingRecoverer deadLetterPublishingRecoverer = new DeadLetterPublishingRecoverer(eventKafkaTemplate);
        deadLetterPublishingRecoverer.setFailIfSendResultIsError(true);

        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetterPublishingRecoverer, fixedBackOff);


        handler.addNotRetryableExceptions(
                UnsupportedRefundEventTypeException.class
        );

        return handler;
    }

    @Bean
    public NewTopic createNewTopic(@Value("${app.kafka.topic}") String topic){
        return TopicBuilder.name(topic + "-dlt")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
