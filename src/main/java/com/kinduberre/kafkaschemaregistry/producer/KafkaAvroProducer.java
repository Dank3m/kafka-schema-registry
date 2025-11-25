package com.kinduberre.kafkaschemaregistry.producer;

import com.kinduberre.kafkaschemaregistry.dto.Employee;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class KafkaAvroProducer {

    @Value("${topic.name}")
    private String topicName;

    private final KafkaTemplate<String, Employee>  template;

    public KafkaAvroProducer(KafkaTemplate<String, Employee> template) {
        this.template = template;
    }

    public void send(Employee employee){
        CompletableFuture<SendResult<String, Employee>> future = template.send(topicName, UUID.randomUUID().toString(), employee);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Message sent successfully to topic: " + result.getRecordMetadata().topic() +
                        " partition: " + result.getRecordMetadata().partition() +
                        " offset: " + result.getRecordMetadata().offset());
            } else {
                System.err.println("Error sending message: " + ex.getMessage());
            }
        });
    }
}
