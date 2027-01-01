package com.example.refund_kafka_lab.config;

import com.example.refund_kafka_lab.event.RefundEvent;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.support.serializer.StringOrBytesSerializer;

import java.util.Map;

@Configuration
public class KafkaProducerConfig {
    @Bean
    public ProducerFactory<?,?> producerFactory(KafkaProperties kafkaProperties){
        Map<String, Object> configs = KafkaConfigBuilder.of(kafkaProperties).producer().build();

        DelegatingByTypeSerializer serializer = new DelegatingByTypeSerializer(Map.of(
                RefundEvent.class, new JacksonJsonSerializer<>(),
                byte[].class, new StringOrBytesSerializer()
        ));

        return new DefaultKafkaProducerFactory<String, Object>(configs, null, serializer);
    }
}
