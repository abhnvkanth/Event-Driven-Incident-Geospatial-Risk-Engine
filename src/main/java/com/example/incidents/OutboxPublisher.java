package com.example.incidents;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final boolean enabled;

    public OutboxPublisher(OutboxRepository outbox, KafkaTemplate<String, String> kafka,
                           @Value("${outbox.enabled:true}") boolean enabled) {
        this.outbox = outbox;
        this.kafka = kafka;
        this.enabled = enabled;
    }

    @Scheduled(fixedDelay = 500)
    public void publishPending() {
        if (!enabled) {
            return;
        }
        List<OutboxMessage> pending = outbox.findTop100BySentAtIsNullOrderByIdAsc();
        for (OutboxMessage message : pending) {
            try {
                kafka.send(message.getTopic(), message.getMessageKey(), message.getPayload())
                        .get(5, TimeUnit.SECONDS);
                message.markSent();
                outbox.save(message);
            } catch (Exception e) {
                log.error("Outbox publish failed for message {}, will retry", message.getId(), e);
                return;
            }
        }
    }
}