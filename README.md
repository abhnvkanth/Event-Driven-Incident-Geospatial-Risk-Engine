# Event-Driven Incident & Geospatial Risk Engine

Backend that ingests events through Kafka and raises location-based alerts using PostGIS.

## Tech
Java 21, Spring Boot, Apache Kafka, PostgreSQL/PostGIS, Docker Compose

## Working so far
- REST endpoint publishes events to Kafka
- Consumer stores events in PostgreSQL
- Alert when 5 outages occur within 10 km in 2 minutes

## Run locally
Requires Docker Desktop and JDK 21 or newer.

    docker compose up -d
    .\mvnw.cmd spring-boot:run