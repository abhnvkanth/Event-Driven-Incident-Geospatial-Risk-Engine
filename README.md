# Event-Driven Incident & Geospatial Risk Engine

An asynchronous backend that ingests events through Kafka, applies location-based rules with PostGIS, and pushes incidents to a live Leaflet map and a webhook. It is built and tested to keep working through failures, not only on the happy path.

![Live map](docs/map.png)

## Architecture

```
POST /events -> Kafka: events.raw -> Rule engine (PostGIS)
                                          |
                          one DB transaction: event + incident + outbox row
                                          |
                                   Outbox publisher
                                          |
                                    Kafka: alerts
                                          |
                  Alert dispatcher -> webhook   (on failure: retries -> alerts.DLT)

Live map: WebSocket /live pushes every incident change to the Leaflet page
Resolver: background job closes incidents that have gone quiet
```

## Tech

Java 21+, Spring Boot, Spring for Apache Kafka, Spring WebSocket, Spring Data JPA, PostgreSQL + PostGIS, Leaflet.js, Docker Compose, JUnit 5 + Mockito

## What it does

- **Ingest:** `POST /events` validates the JSON, adds an `eventId` (if missing) and an ingestion timestamp, publishes to `events.raw`, and returns immediately.
- **Rule engine:** a consumer stores each event and uses PostGIS `ST_DWithin` to check the rule **5 outages within 10 km in 2 minutes creates an incident**. While an open incident exists within 10 km, no new one is created.
- **Live map:** new and updated incidents appear on a Leaflet map over WebSocket (`/live`) with no refresh. Open incidents are red, resolved ones green.
- **Incident lifecycle:** incidents auto-resolve after a quiet period (`incidents.quiet-minutes`, default 10) and can be resolved by hand, after which the area can alert again.
- **Reliable alerting (transactional outbox):** the incident and its alert are written in one database transaction. A separate publisher sends outbox rows to the `alerts` topic, so a crash between saving and publishing cannot lose an alert.
- **Alert delivery:** a separate consumer reads `alerts` and calls a webhook with an `Idempotency-Key` header.
- **Failure handling:** failed deliveries are retried with exponential backoff (about 1, 2, 4 and 8 seconds), then published to the dead-letter topic `alerts.DLT`. Messages that can never succeed (unparseable JSON) skip the retries and go straight to `events.raw.DLT`.
- **Duplicate protection:** events carry a unique `eventId`, and handled alerts are recorded in `processed_alert`, so a message delivered twice is processed once.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/events` | Submit an event, e.g. `{"type":"OUTAGE","lat":27.7,"lon":85.3}` |
| `GET` | `/incidents` | List all incidents as JSON |
| `POST` | `/incidents/{id}/resolve` | Resolve an incident manually |
| `WS` | `/live` | WebSocket stream of incident changes |
| `GET` | `/` | The live map |

## Run locally

Requires Docker Desktop and JDK 21 or newer.

```powershell
docker compose up -d
.\mvnw.cmd spring-boot:run
```

Open `http://localhost:8080` for the map.

Send five outages close together to trigger an incident:

```powershell
1..5 | ForEach-Object { Invoke-RestMethod -Method Post -Uri http://localhost:8080/events -ContentType "application/json" -Body '{"type":"OUTAGE","lat":27.7,"lon":85.3}' }
```

To receive webhook alerts, pass a URL when starting the app (nothing private ends up in the repository). When no URL is set, alerts are only logged.

```powershell
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--alerts.webhook-url=https://your-webhook-url"
```

## Tests

```powershell
.\mvnw.cmd test "-Dtest=EventConsumerTest"
```

`EventConsumerTest` has 7 unit tests for the rule logic, using mocked repositories (no Docker needed). They cover the threshold boundary, suppression of repeat incidents, other event types, duplicate events, the after-commit map push, and malformed JSON.

## Load test

`loadtest/LoadTest.java` sends events at a fixed rate and runs a local webhook receiver, so each run measures real HTTP delivery. Every location receives exactly 5 events, so each location should produce exactly one alert.

```powershell
# start the app with the load tool's receiver as the webhook
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--alerts.webhook-url=http://localhost:9100/hook"

# args: number of locations, events per second
java loadtest/LoadTest.java 200 50
```

Latency is stored per alert in `processed_alert.latency_ms`, from the API receiving the event that crossed the threshold until the webhook call finished.

For clean runs: wait until consumer lag is 0, clear the tables, and warm the app up first.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group incident-engine
docker compose exec db psql -U app -d incidents -c "truncate table event, incident, outbox_message, processed_alert;"
```

## Performance

Measured on one laptop (Intel Core i5-13450H, 16 GB RAM) with the app, Kafka, PostgreSQL and the load generator all running on it. The webhook receiver answers instantly, so a real webhook would be slower.

| Load | Runs | Alerts delivered | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 50 events/s (3,000/min) | 3 | 200/200 in every run | 0.38–0.41 s | 0.63–0.64 s | 0.65–0.66 s |
| 75 events/s | 1 | 300/300 | 1.8 s | 3.0 s | 3.1 s |
| 100 events/s | 4 | 400/400 in every run | 0.7–7.6 s | 1.0–15.4 s | 1.3–15.7 s |
| 200 events/s | 1 | 800/800 | 16.4 s | 26.1 s | 27.2 s |

**What this shows**

- **Comfortable load (50 events/s):** stable and repeatable, with p95 under 0.65 s.
- **Near capacity (75–100 events/s):** no alert was ever lost, but latency was unstable. The same test gave a p95 between 1.0 s and 15.4 s, because the single consumer's throughput varies on a shared laptop and any slowdown builds a backlog that takes time to drain.
- **Overload (200 events/s):** the consumer fell about 27 s behind, Kafka held the backlog, and every alert was still delivered with nothing left unsent in the outbox.
- **Cold start:** the first 500 events after startup took about 14 ms each inside the consumer, against about 6 ms once warm, so benchmarks run only on a warmed-up app.
- **Latency floor:** much of the roughly 0.4 s median at low load is probably the 500 ms outbox polling interval. This is an untested hypothesis; lowering the interval would test it.
- **Spatial indexes:** GiST indexes (`data.sql`) made no measurable difference at this table size, and PostgreSQL still chose a sequential scan on a few thousand rows.

## Failure testing

### Crash between database commit and Kafka publish

1. Started the app with the outbox publisher disabled (`--outbox.enabled=false`) to simulate a crash after commit.
2. Sent 5 outage events. The incident and its outbox row were committed, but `sent_at` stayed empty.
3. Restarted normally. The publisher delivered the pending alert from the outbox.

```
 id | topic  |          created_at           |            sent_at
----+--------+-------------------------------+-------------------------------
  2 | alerts | 2026-12-23 17:02:08.066256+00 | 2026-12-23 17:03:46.397134+00
```

The alert survived the crash and was delivered after restart.

### Unreachable webhook

With the webhook pointing at a dead address, delivery was retried with exponential backoff and the alert was then published to `alerts.DLT`. Reading that topic returned the incident JSON, so the alert was kept and not lost.

### Poison messages on `events.raw`

Published malformed messages straight to Kafka (`this is not json`, `still not json`, and valid JSON with `"lat":"abc"`), bypassing the API's validation.

- **Before the fix:** the consumer retried the bad message with backoff for about 15 seconds, so valid events behind it were delayed by the same amount.
- **After the fix:** parse errors are non-retryable and go straight to `events.raw.DLT`. Valid events that followed produced an alert in under 1 second, and all three bad messages were preserved in the dead-letter topic.

Temporary failures, such as the database being down, are still retried with backoff.

### Overload

At 200 events/s (about twice the sustainable rate) all 800 alerts were delivered, with 0 unsent outbox rows, about 27 s after sending stopped.

## Design decisions

- **Why Kafka between the API and the rule engine?** The API keeps accepting events when processing is slow or briefly down. Kafka holds events until the consumer catches up, which the overload test shows.
- **Why an outbox?** Saving to the database and publishing to Kafka cannot be one atomic step. Writing the alert to the database in the same transaction, then publishing it separately, removes the crash gap.
- **Delivery guarantee:** at-least-once, made harmless by deduplication (`eventId`, `processed_alert`) and the `Idempotency-Key` header on webhook calls. If the webhook succeeds but the app crashes before recording it, the webhook is called again after restart, so the receiver must honour the key.
- **Retry classification:** only failures that can succeed later are retried. Permanent errors skip retries so they don't block the partition.
- **Map updates after commit:** the WebSocket push runs only after the transaction commits, so the map never shows an incident that was rolled back.
- **Polling publisher:** the outbox publisher polls every 500 ms. It is simple, but change data capture (such as Debezium) would be the upgrade at larger scale. Running several app instances would also need `SELECT ... FOR UPDATE SKIP LOCKED` on the outbox.

## Known limitations

- The rule consumer is single-threaded. Adding threads safely needs events keyed by location first, otherwise two threads could each see no open incident and create duplicates.
- There is one rule (outage clusters) and one delivery channel (webhook).
- Resolving an incident does not publish a "resolved" alert.
- No authentication on the API.
- Benchmarks come from one shared laptop and are not a production capacity claim.

## Roadmap

- [x] Kafka ingest, PostGIS rule, incident store
- [x] Live Leaflet map over WebSocket
- [x] Transactional outbox, webhook delivery, retries, dead-letter topics
- [x] Duplicate protection for events and alerts
- [x] Incident auto-resolve and manual resolve
- [x] Poison-message handling
- [x] Load test and measured latency
- [x] Unit tests for the rule logic
- [ ] Integration test with Testcontainers (real Kafka and PostGIS)
- [ ] GitHub Actions workflow running the tests on every push
- [ ] Second rule (weather, delivery delays) and an email channel
- [ ] Key events by location so the consumer can run in parallel
