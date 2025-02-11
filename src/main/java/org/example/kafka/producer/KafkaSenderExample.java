package org.example.kafka.producer;

import lombok.extern.log4j.Log4j2;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.kafka.user.UserMessage;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
@Log4j2
public class KafkaSenderExample {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, UserMessage> userKafkaTemplate;

    public KafkaSenderExample(@Qualifier("stringKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
                              @Qualifier("userKafkaTemplate") KafkaTemplate<String, UserMessage> userKafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.userKafkaTemplate = userKafkaTemplate;
    }

    public void send(String topicName, String message) {
        final ProducerRecord<String, String> record = new ProducerRecord<>(topicName, message);
        log.info("Sending payload: {} to the topic {}", message, topicName);
        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(record);
        future.whenComplete((r, e) -> {
            if (e != null) {
                log.error("Error while sending payload", e);
            } else {
                log.debug("Message sent successfully");
            }
        });
    }

    public void sendCustomMessage(String topicName, UserMessage user) {
        log.info("Sending Json serialized payload: {}", user);
        userKafkaTemplate.send(topicName, user);
    }
}
