package com.example.incidents;

import java.util.UUID;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

@RestController
public class EventController {
    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper mapper;

    public EventController(KafkaTemplate<String, String> kafka, JsonMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    @Bean
    NewTopic rawEvents() {
        return new NewTopic("events.raw", 3, (short) 1);
    }

    @PostMapping("/events")
    public ResponseEntity<String> publish(@RequestBody String body) {
        JsonNode node;
        try {
            node = mapper.readTree(body);
        } catch (JacksonException e) {
            return ResponseEntity.badRequest().body("invalid JSON");
        }
        if (!(node instanceof ObjectNode obj)) {
            return ResponseEntity.badRequest().body("expected a JSON object");
        }
        if (!obj.hasNonNull("eventId")) {
            obj.put("eventId", UUID.randomUUID().toString());
        }
        obj.put("ingestedAt", System.currentTimeMillis());
        kafka.send("events.raw", mapper.writeValueAsString(obj)).join();
        return ResponseEntity.ok("queued");
    }
}