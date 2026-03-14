package com.karthik.KafkaProducer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic createTopic() {
        String topic = "multi-topic";
        int partitions = 3;
        short replicationFactor = 1;

        System.out.printf("Creating topic {%s}", topic);
        System.out.printf("Partitions: %d, ReplicationFactor: %d\n", partitions, replicationFactor);
        return new NewTopic(topic, partitions, replicationFactor);
    }
}
