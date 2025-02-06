package org.example.kafka.generator;

import org.example.kafka.user.User;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class MessageGeneratorService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, User> userKafkaTemplate;

    public MessageGeneratorService(KafkaTemplate<String, String> kafkaTemplate,
                                KafkaTemplate<String, User> userKafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.userKafkaTemplate = userKafkaTemplate;
    }

    public void sendMessage(String message, String topicName) {
        kafkaTemplate.send(topicName, message);
    }

    public void sendCustomMessage(User user, String topicName) {
        userKafkaTemplate.send(topicName, user);
    }

    @Scheduled(fixedRate = 1000)
    public void sendRegularStringMessage() {
        String topic = "topic-1";
        String message = "Hello Kafka " + System.currentTimeMillis();
        sendMessage(message, topic);
    }

    @Scheduled(fixedRate = 1000, initialDelay = 500)
    public void sendRegularUserMessage() {
        String topic = "topic-3";
        String message = "Hello Kafka " + System.currentTimeMillis();
        User user = new User(message);
        sendCustomMessage(user, topic);
    }
}
