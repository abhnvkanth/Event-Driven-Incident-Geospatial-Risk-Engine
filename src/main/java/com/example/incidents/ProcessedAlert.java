package com.example.incidents;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
public class ProcessedAlert {
    @Id
    private String alertId;

    private Instant handledAt;
    private Long latencyMs;

    protected ProcessedAlert() {}

    public ProcessedAlert(String alertId, Long latencyMs) {
        this.alertId = alertId;
        this.handledAt = Instant.now();
        this.latencyMs = latencyMs;
    }
}