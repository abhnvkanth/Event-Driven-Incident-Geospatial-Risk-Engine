# Event-Driven Incident & Geospatial Risk Engine

An asynchronous backend that ingests events through Kafka, applies location-based rules with PostGIS, and pushes incidents to a live Leaflet map and a webhook. It is built to keep working through failures, not just on the happy path.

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

Live map: WebSocket /live pushes each new incident to the Leaflet page
```

## Tech

Java 21+, Spring Boot, Spring for Apache Kafka, Spring WebSocket, PostgreSQL + PostGIS, Leaflet.js, Docker Compose

## What works today

- **Ingest:** `POST /events` publishes an event to the `events.raw` Kafka topic and returns immediately.
- **Rule engine:** a consumer stores each event and uses PostGIS `ST_DWithin` to check the rule: **5 outages within 10 km in 2 minutes creates an incident.**
- **No repeat alerts:** while an open incident exists within 10 km, no new one is created.
- **Live map:** new incidents appear on a Leaflet map through WebSocket (`/live`) without refreshing. `GET /incidents` returns existing incidents.
- **Reliable alerting (transactional outbox):** the incident and its alert are written in one database transaction. A separate publisher sends outbox rows to the `alerts` topic, so a crash between saving and publishing cannot lose an alert.
- **Alert delivery:** a separate consumer reads `alerts` and calls a webhook.
- **Failure handling:** failed deliveries are retried with exponential backoff (about 1, 2, 4 and 8 seconds). Messages that still fail are kept in the dead-letter topic `alerts.DLT` instead of being dropped.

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

To receive webhook alerts, set `alerts.webhook-url` in `src/main/resources/application.properties`. When it is empty, alerts are only logged. Don't commit a real webhook URL.

## Failure testing
### Poison messages on `events.raw`
Published malformed messages straight to Kafka (`this is not json`, `still not json`, and valid JSON with `"lat":"abc"`), bypassing the API's validation.

- **Before the fix:** the consumer retried a bad message with exponential backoff for about 15 seconds, so valid events behind it were delayed by the same amount.
- **After the fix:** parse errors are treated as non-retryable and go straight to `events.raw.DLT`. The following valid events produced an alert in under 1 second, and all three bad messages were preserved in the dead-letter topic.

Temporary failures, such as the database being down, are still retried with backoff.

## Performance

Measured on one laptop (Intel Core i5-13450H, 16 GB RAM) with the app, Kafka, PostgreSQL and the load generator all running on it. Latency is measured from the API receiving the event that crosses the alert threshold until the webhook call completes, against a local webhook receiver. Each run sent 5 outage events per location. Tables were cleared and consumer lag was 0 before every run, and the app was warmed up first.

| Rate | Runs | Alerts delivered | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 50 events/s (3,000/min) | 3 | 200/200 every run | 0.38–0.41 s | 0.63–0.64 s | 0.65–0.66 s |

**Near capacity (75–100 events/s):** all alerts were still delivered in every run, but latency was unstable. p95 ranged from 1.0 s to 15.4 s across runs of the same test, because the consumer's throughput varies on a shared laptop and a small slowdown builds a backlog.

**Overload (200 events/s):** the consumer fell about 27 s behind, but Kafka held the backlog and all 800 alerts were delivered with nothing left unsent.

**Cold start:** the first ~500 events after startup were processed at about 14 ms each, against about 6 ms once warm.

**What these numbers don't show:** the webhook receiver answers instantly, and a real one would be slower. A separate test on a dedicated machine would be needed for production capacity claims.

### Crash between database commit and Kafka publish

1. Started the app with the outbox publisher disabled (`--outbox.enabled=false`) to simulate a crash after commit.
2. Sent 5 outage events. The incident and its outbox row were committed, but `sent_at` stayed empty.
3. Restarted normally. The publisher delivered the pending alert from the outbox.

```
 id | topic  |          created_at           |            sent_at
----+--------+-------------------------------+-------------------------------
  2 | alerts | 2026-12-23 17:02:08.066256+00 | 2026-12-23 17:03:46.397134+00
```

Result: the alert survived the crash and was delivered after restart (created 17:02:08, sent 17:03:46).

### Unreachable webhook

With the webhook pointing at a dead address, delivery was retried with exponential backoff and the alert was then published to `alerts.DLT`. Reading that topic returned the incident JSON, so the alert was kept rather than lost.

## Design decisions

- **Why Kafka between the API and the rule engine?** The API can accept events even if processing is slow or briefly down. Kafka holds events until the consumer catches up.
- **Why an outbox?** Saving to the database and publishing to Kafka cannot be a single atomic step. Writing the alert to the database in the same transaction, then publishing it separately, removes the crash gap.
- **Delivery guarantee:** at-least-once. If the publisher crashes after sending to Kafka but before marking a row sent, that alert is sent again on restart. Duplicate protection is planned.
- **Polling publisher:** the outbox publisher polls every 500 ms. It is simple, but change data capture (such as Debezium) would be the upgrade at larger scale. Running several app instances would also need `SELECT ... FOR UPDATE SKIP LOCKED`.

## Roadmap

- [ ] Duplicate protection with unique event IDs and an idempotent dispatcher
- [ ] Resolve incidents so an area can alert again
- [ ] More rules (weather alerts, delivery delays) and an email channel
- [ ] Poison-message test for `events.raw` (dead-letter topic `events.raw.DLT` is configured but not yet tested)
- [ ] Automated tests
- [ ] Load test with measured throughput and p95 dispatch latency