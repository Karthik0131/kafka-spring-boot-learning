package com.karthik.KafkaProducer.service;

import com.karthik.KafkaProducer.dto.Customer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;

import static org.apache.logging.log4j.util.StringBuilders.equalsIgnoreCase;

@Service
public class KafkaMessagePublisher {

    @Autowired
    private KafkaTemplate<String,Customer> kafkaTemplate;

//    public void sendMessageToTopic(String message){
//        CompletableFuture<SendResult<String, Object>> send = kafkaTemplate.send("karthik-config-topic", message);
//        send.whenComplete((r,e)->{
//            if(e!=null){
//                System.out.println("Unable to send message due to exception : "+e.getMessage());
//            }else {
//                System.out.printf("Successfully sent message to Topic : %s Offset : %s %n",
//                        message,r.getRecordMetadata().offset());
//            }
//        });
//    }

    public void sendEventToTopic(Customer customer) {

        try {

            String topic = "multi-topic";

            List<String> departments = Arrays.asList("sales", "admin", "general");
            Random random = new Random();

            for (int i = 0; i < 1000; i++) {

                String dept = departments.get(random.nextInt(departments.size()));
                customer.setDept(dept);

                CompletableFuture<SendResult<String, Customer>> sendCustomerEvent =
                        kafkaTemplate.send(topic, dept, customer);

                int messageNumber = i;

                sendCustomerEvent.whenComplete((r, e) -> {
                    if (e != null) {
                        System.out.println("Unable to send message " + messageNumber + " due to exception: " + e.getMessage());
                    } else {
                        System.out.printf(
                                "Message %d -> Dept: %s | Partition: %d | Offset: %d%n",
                                messageNumber,
                                dept,
                                r.getRecordMetadata().partition(),
                                r.getRecordMetadata().offset()
                        );
                    }
                });
            }

        } catch (Exception e) {
            System.out.println("Unable to send customer object due to exception: " + e);
        }
    }
}
