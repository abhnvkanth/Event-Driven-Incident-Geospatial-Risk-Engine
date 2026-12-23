package com.example.incidents;

import java.time.Instant;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

@Entity
public class ProcessedAlert {
    @Id
    private String alertId;

    private Instant handledAt;

    protected ProcessedAlert() {}

    public ProcessedAlert(String alertId) {
        this.alertId = alertId;
        this.handledAt = Instant.now();
    }
}