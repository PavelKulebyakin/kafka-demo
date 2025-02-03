package org.example.kafka.consumer;

import lombok.extern.log4j.Log4j2;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@Log4j2
public class KafkaListenerExample {

    @KafkaListener(topics = "topic-1,topic-2", groupId = "group-1")
    void listener1(@Payload String payload,
                   @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.info("Received message [{}] from group-1, partition-{}",
                payload,
                partition);
    }
}
