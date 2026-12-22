package com.example.incidents;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class AlertDispatcher {
    private static final Logger log = LoggerFactory.getLogger(AlertDispatcher.class);
    private final RestClient http = RestClient.create();
    private final String webhookUrl;

    public AlertDispatcher(@Value("${alerts.webhook-url:}") String webhookUrl) {
        this.webhookUrl = webhookUrl;
    }

    @KafkaListener(topics = "alerts", groupId = "alert-dispatcher")
    public void dispatch(String alertJson) {
        if (webhookUrl.isBlank()) {
            log.info("No webhook configured, alert not sent: {}", alertJson);
            return;
        }
        http.post()
                .uri(webhookUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .body(alertJson)
                .retrieve()
                .toBodilessEntity();
        log.info("Webhook delivered: {}", alertJson);
    }
}