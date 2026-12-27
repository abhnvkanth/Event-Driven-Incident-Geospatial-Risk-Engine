package com.example.incidents;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class AlertDispatcher {
    private static final Logger log = LoggerFactory.getLogger(AlertDispatcher.class);
    private final RestClient http = RestClient.create();
    private final ProcessedAlertRepository processed;
    private final IncidentRepository incidents;
    private final String webhookUrl;

    public AlertDispatcher(ProcessedAlertRepository processed, IncidentRepository incidents,
                           @Value("${alerts.webhook-url:}") String webhookUrl) {
        this.processed = processed;
        this.incidents = incidents;
        this.webhookUrl = webhookUrl;
    }

    @KafkaListener(topics = "alerts", groupId = "alert-dispatcher")
    public void dispatch(String alertJson, @Header(KafkaHeaders.RECEIVED_KEY) String alertId) {
        if (processed.existsById(alertId)) {
            log.info("Duplicate alert {} skipped", alertId);
            return;
        }

        if (webhookUrl.isBlank()) {
            log.info("No webhook configured, alert not sent: {}", alertJson);
        } else {
            http.post()
                    .uri(webhookUrl)
                    .contentType(MediaType.APPLICATION_JSON)
                    .header("Idempotency-Key", alertId)
                    .body(alertJson)
                    .retrieve()
                    .toBodilessEntity();
            log.info("Webhook delivered: {}", alertJson);
        }

        long deliveredAt = System.currentTimeMillis();
        Long latencyMs = incidents.findById(Long.parseLong(alertId))
                .map(Incident::getTriggerIngestedAt)
                .map(ingestedAt -> deliveredAt - ingestedAt)
                .orElse(null);

        processed.save(new ProcessedAlert(alertId, latencyMs));
    }
}