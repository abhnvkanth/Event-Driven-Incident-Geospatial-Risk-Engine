package com.example.incidents;

import java.time.Instant;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;

@Entity
public class Incident {
    @Id @GeneratedValue
    private Long id;

    private String type;
    private Double lat;
    private Double lon;
    private String status;
    private Instant createdAt;
    private Instant resolvedAt;
    private Long triggerIngestedAt;

    protected Incident() {}

    public Incident(String type, double lat, double lon, Long triggerIngestedAt) {
        this.type = type;
        this.lat = lat;
        this.lon = lon;
        this.status = "OPEN";
        this.createdAt = Instant.now();
        this.triggerIngestedAt = triggerIngestedAt;
    }

    public void resolve() {
        this.status = "RESOLVED";
        this.resolvedAt = Instant.now();
    }

    public Long getId() { return id; }
    public String getType() { return type; }
    public Double getLat() { return lat; }
    public Double getLon() { return lon; }
    public String getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getResolvedAt() { return resolvedAt; }
    public Long getTriggerIngestedAt() { return triggerIngestedAt; }
}