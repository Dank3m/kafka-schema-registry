package com.kinduberre.kafkaschemaregistry.controller;

import com.kinduberre.kafkaschemaregistry.dto.Employee;
import com.kinduberre.kafkaschemaregistry.producer.KafkaAvroProducer;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {
    private final KafkaAvroProducer producer;

    public EventController(KafkaAvroProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/events")
    public String sendMessage(@RequestBody Employee employee){
    System.out.println("Received request to send message: " + employee);
        // Implementation to send message using producer
        producer.send(employee);
        return "Message sent";
    }
}
