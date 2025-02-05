package org.example.kafka.producer;

import lombok.extern.log4j.Log4j2;
import org.example.kafka.user.User;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@Log4j2
public class KafkaSenderExample {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, User> userKafkaTemplate;

    public KafkaSenderExample(@Qualifier("stringKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
                              @Qualifier("userKafkaTemplate") KafkaTemplate<String, User> userKafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.userKafkaTemplate = userKafkaTemplate;
    }

    public void sendMessage(String message, String topicName) {
        log.info("Sending message: {}", message);
        kafkaTemplate.send(topicName, message);
    }

    public void sendCustomMessage(User user, String topicName) {
        log.info("Sending Json serialized message: {}", user);
        userKafkaTemplate.send(topicName, user);
    }
}
