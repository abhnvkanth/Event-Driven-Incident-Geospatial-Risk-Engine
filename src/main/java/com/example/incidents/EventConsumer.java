package com.example.incidents;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

@Component
public class EventConsumer {
    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);
    private final EventRepository repository;
    private final JsonMapper mapper;

    record Incoming(String type, double lat, double lon) {}

    public EventConsumer(EventRepository repository, JsonMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "events.raw")
    public void consume(String payload) {
        Incoming in = mapper.readValue(payload, Incoming.class);
        repository.save(new Event(in.type(), in.lat(), in.lon(), payload));

        long count = repository.countNearby(in.type(), in.lat(), in.lon(),
                Instant.now().minusSeconds(120));

        if ("OUTAGE".equals(in.type()) && count >= 5) {
            log.warn("ALERT: {} outages near {}, {}", count, in.lat(), in.lon());
        }
    }
}