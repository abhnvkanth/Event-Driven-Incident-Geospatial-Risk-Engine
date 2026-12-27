package com.example.incidents;

import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import tools.jackson.databind.json.JsonMapper;

@Component
public class EventConsumer {
    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);
    private final EventRepository repository;
    private final IncidentRepository incidents;
    private final OutboxRepository outbox;
    private final LiveUpdates live;
    private final JsonMapper mapper;

    record Incoming(String eventId, String type, double lat, double lon, Long ingestedAt) {}

    public EventConsumer(EventRepository repository, IncidentRepository incidents,
                         OutboxRepository outbox, LiveUpdates live, JsonMapper mapper) {
        this.repository = repository;
        this.incidents = incidents;
        this.outbox = outbox;
        this.live = live;
        this.mapper = mapper;
    }

    @KafkaListener(topics = "events.raw")
    @Transactional
    public void consume(String payload) {
        Incoming in = mapper.readValue(payload, Incoming.class);

        if (in.eventId() != null && repository.existsByEventId(in.eventId())) {
            log.info("Duplicate event {} skipped", in.eventId());
            return;
        }

        repository.save(new Event(in.eventId(), in.type(), in.lat(), in.lon(), payload));

        long count = repository.countNearby(in.type(), in.lat(), in.lon(),
                Instant.now().minusSeconds(120));

        if ("OUTAGE".equals(in.type()) && count >= 5
                && !incidents.openNearby(in.type(), in.lat(), in.lon())) {
            Incident incident = incidents.save(
                    new Incident(in.type(), in.lat(), in.lon(), in.ingestedAt()));
            outbox.save(new OutboxMessage("alerts", String.valueOf(incident.getId()),
                    mapper.writeValueAsString(incident)));

            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            live.send(incident);
                        }
                    });

            log.warn("ALERT: {} outages near {}, {}", count, in.lat(), in.lon());
        }
    }
}