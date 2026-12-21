package com.example.incidents;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class EventController {
    private final KafkaTemplate<String, String> kafka;

    public EventController(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @Bean
    NewTopic rawEvents() {
        return new NewTopic("events.raw", 3, (short) 1);
    }

    @PostMapping("/events")
    public String publish(@RequestBody String body) {
        kafka.send("events.raw", body).join();
        return "queued";
    }
}