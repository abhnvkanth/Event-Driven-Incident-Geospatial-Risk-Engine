package com.example.incidents;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class TopicConfig {

    @Bean
    NewTopic alertsTopic() {
        return new NewTopic("alerts", 3, (short) 1);
    }

    @Bean
    NewTopic alertsDlt() {
        return new NewTopic("alerts.DLT", 3, (short) 1);
    }

    @Bean
    NewTopic eventsRawDlt() {
        return new NewTopic("events.raw.DLT", 3, (short) 1);
    }
}