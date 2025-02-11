package org.example.kafka.generator;

import lombok.RequiredArgsConstructor;
import org.example.kafka.producer.KafkaSenderExample;
import org.example.kafka.user.UserMessage;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;


@Service
@RequiredArgsConstructor
public class MessageGeneratorService {

    private final KafkaSenderExample kafkaSenderExample;

    public void sendMessage(String topicName, String message) {
        kafkaSenderExample.send(topicName, message);
    }

    public void sendCustomMessage(String topicName, UserMessage user) {
        kafkaSenderExample.sendCustomMessage(topicName, user);
    }

    @Scheduled(fixedRate = 2000)
    public void sendRegularStringMessage() {
        String topic = "topic1";
        String message = "Hello Kafka %d".formatted(System.currentTimeMillis());
        sendMessage(topic, message);
    }

    @Scheduled(fixedRate = 2000, initialDelay = 500)
    public void sendRegularUserMessage() {
        String topic = "topic2";
        String message = "Hello Kafka %d from user".formatted(System.currentTimeMillis());
        UserMessage user = new UserMessage(message);
        sendCustomMessage(topic, user);
    }
}
