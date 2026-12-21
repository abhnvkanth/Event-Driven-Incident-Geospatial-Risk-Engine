package com.example.incidents;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.Id;

@Entity
public class Event {
    @Id @GeneratedValue
    private Long id;

    private String type;
    private Double lat;
    private Double lon;
    private Instant receivedAt;

    @Column(columnDefinition = "text")
    private String payload;

    protected Event() {}

    public Event(String type, double lat, double lon, String payload) {
        this.type = type;
        this.lat = lat;
        this.lon = lon;
        this.payload = payload;
        this.receivedAt = Instant.now();
    }
}