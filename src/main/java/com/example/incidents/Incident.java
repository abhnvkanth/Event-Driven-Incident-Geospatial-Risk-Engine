package com.example.incidents;

import jakarta.persistence.*;
import java.time.Instant;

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

    protected Incident() {}

    public Incident(String type, double lat, double lon) {
        this.type = type;
        this.lat = lat;
        this.lon = lon;
        this.status = "OPEN";
        this.createdAt = Instant.now();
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
}