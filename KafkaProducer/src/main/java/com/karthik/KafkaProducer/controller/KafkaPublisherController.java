package com.karthik.KafkaProducer.controller;

import com.karthik.KafkaProducer.dto.Customer;
import com.karthik.KafkaProducer.service.KafkaMessagePublisher;

import org.springframework.http.ResponseEntity;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class KafkaPublisherController {

    private final KafkaMessagePublisher kafkaMessagePublisher;

    public KafkaPublisherController(KafkaMessagePublisher kafkaMessagePublisher) {
        this.kafkaMessagePublisher = kafkaMessagePublisher;
    }

//    @PostMapping("/publish")
//    public ResponseEntity<?> publishMessage(@RequestBody String message){
//
//        for(int i=0;i<10000;i++) {
//            kafkaMessagePublisher.sendMessageToTopic(message+":"+i);
//        }
//        return ResponseEntity.ok().build();
//    }

    @PostMapping("/publish-customer")
    public void sendCustomerEvent(@RequestBody Customer customer){

        kafkaMessagePublisher.sendEventToTopic(customer);
    }


}
