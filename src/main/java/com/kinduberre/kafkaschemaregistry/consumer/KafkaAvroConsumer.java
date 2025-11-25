package com.kinduberre.kafkaschemaregistry.consumer;

import com.kinduberre.kafkaschemaregistry.dto.Employee;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class KafkaAvroConsumer {

    @KafkaListener(topics = "${topic.name}", groupId = "kindu-group")
    public void  read(ConsumerRecord<String, Employee> record) {
        String key = record.key();
        Employee value = record.value();

        log.info("Received message: " + value +
                " from topic: " + record.topic() +
                " key: " + key +
                " partition: " + record.partition() +
                " offset: " + record.offset());
    }
}
