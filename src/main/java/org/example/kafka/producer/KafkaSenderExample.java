package org.example.kafka.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.example.kafka.user.User;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Log4j2
public class KafkaSenderExample {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, User> userKafkaTemplate;

    public void send(String topicName, String message) {
        log.info("Sending message: {}", message);
        kafkaTemplate.send(topicName, message);
    }

    public void sendCustomMessage(String topicName, User user) {
        log.info("Sending Json serialized message: {}", user);
        userKafkaTemplate.send(topicName, user);
    }
}
