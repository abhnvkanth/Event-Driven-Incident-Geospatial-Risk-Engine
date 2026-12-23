package com.example.incidents;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
public class OutboxMessage {
    @Id @GeneratedValue
    private Long id;

    private String topic;
    private String messageKey;

    @Column(columnDefinition = "text")
    private String payload;

    private Instant createdAt;
    private Instant sentAt;

    protected OutboxMessage() {}

    public OutboxMessage(String topic, String messageKey, String payload) {
        this.topic = topic;
        this.messageKey = messageKey;
        this.payload = payload;
        this.createdAt = Instant.now();
    }

    public Long getId() { return id; }
    public String getTopic() { return topic; }
    public String getMessageKey() { return messageKey; }
    public String getPayload() { return payload; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getSentAt() { return sentAt; }

    public void markSent() {
        this.sentAt = Instant.now();
    }
}