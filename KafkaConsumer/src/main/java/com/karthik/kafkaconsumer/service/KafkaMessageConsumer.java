package com.karthik.kafkaconsumer.service;

import com.karthik.kafkaconsumer.dto.Customer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;

import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class KafkaMessageConsumer {


    @KafkaListener(topics="customer-event-topic",groupId = "customer-grp123")
    public void consume(Customer customer){

        try{
            System.out.println("Consuming Customer Object: " + customer.toString());
        }catch(Exception e){
            log.error("Consuming Customer Exception: {}" , e.getMessage());
        }
    }

//    @KafkaListener(topics = "multi-topic", groupId = "customer-grp")
//    public void consume(Customer customer,
//                        @Header(KafkaHeaders.RECEIVED_KEY) String key,
//                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
//                        @Header(KafkaHeaders.OFFSET) long offset,
//                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
//
//        System.out.println("Topic: " + topic);
//        System.out.println("Partition: " + partition);
//        System.out.println("Offset: " + offset);
//        System.out.println("Key: " + key);
//        System.out.println("Customer: " + customer);
//    }

 // BETTER WAY TO READ METADATA

//    @KafkaListener(topics = "multi-topic", groupId = "customer-grp")
//    public void consume(ConsumerRecord<String, Customer> record) {
//
//        String key = record.key();
//        Customer customer = record.value();
//        String topic = record.topic();
//        int partition = record.partition();
//        long offset = record.offset();
//
//        System.out.println("Topic: " + topic);
//        System.out.println("Partition: " + partition);
//        System.out.println("Offset: " + offset);
//        System.out.println("Key: " + key);
//        System.out.println("Customer: " + customer);
//    }

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 5000)
    )
    @KafkaListener(topics = "multi-topic", groupId = "customer-grp")
    public void consume(ConsumerRecord<String, Customer> record) {

        String key = record.key();
        Customer customer = record.value();
        String topic = record.topic();
        int partition = record.partition();
        long offset = record.offset();

        System.out.println("Topic: " + topic);
        System.out.println("Partition: " + partition);
        System.out.println("Offset: " + offset);
        System.out.println("Key: " + key);
        System.out.println("Customer: " + customer);
    }

    @DltHandler
    public void listenDLT(ConsumerRecord<String, Customer> record){
        log.info("Listening DLT");
        log.info("Topic: {}", record.topic());
        log.info("Partition: {}", record.partition());
        log.info("Offset: {}", record.offset());
        log.info("Key: {}", record.key());
        log.info("Customer: {}", record.value());

    }


//    // SALES -> Partition 0
//    @KafkaListener(
//            groupId = "sales-consumer-grp",
//            topicPartitions = @TopicPartition(
//                    topic = "multi-topic",
//                    partitions = {"0"}
//            )
//    )
//    public void consumeSales(Customer customer) {
//
//        try {
//            System.out.println("SALES CONSUMER -> Partition 0");
//            System.out.println("Customer : " + customer);
//        } catch (Exception e) {
//            System.out.println("Sales Consumer Error: " + e.getMessage());
//        }
//    }
//
//
//    // ADMIN -> Partition 1
//    @KafkaListener(
//            groupId = "admin-consumer-grp",
//            topicPartitions = @TopicPartition(
//                    topic = "multi-topic",
//                    partitions = {"1"}
//            )
//    )
//    public void consumeAdmin(Customer customer) {
//
//        try {
//            System.out.println("ADMIN CONSUMER -> Partition 1");
//            System.out.println("Customer : " + customer);
//        } catch (Exception e) {
//            System.out.println("Admin Consumer Error: " + e.getMessage());
//        }
//    }
//
//
//    // GENERAL -> Partition 2
//    @KafkaListener(
//            groupId = "general-consumer-grp",
//            topicPartitions = @TopicPartition(
//                    topic = "multi-topic",
//                    partitions = {"2"}
//            )
//    )
//    public void consumeGeneral(Customer customer) {
//
//        try {
//            System.out.println("GENERAL CONSUMER -> Partition 2");
//            System.out.println("Customer : " + customer);
//        } catch (Exception e) {
//            System.out.println("General Consumer Error: " + e.getMessage());
//        }
//    }
}
